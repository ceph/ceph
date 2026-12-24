// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:nil -*-
// vim: ts=8 sw=2 sts=2 expandtab

/*
 * ceph_test_rados_client_ops: what CephFS clients, the MDS, its tools and libcephsqlite send.
 */

#include "cls/cephfs/cls_cephfs.h"
#include "cls/lock/cls_lock_client.h"

#include "Actors.h"

namespace client_ops {

using std::string;
using std::vector;
using ceph::decode;
using ceph::encode;
using namespace std::chrono_literals;

namespace {

/// An MDS may write to a full pool: its Objecter sets this on all it sends, on reads too
const int MDS = librados::OPERATION_FULL_FORCE;
/// When it truncates a file it gives no time: an object keeps the one that it has
constexpr ceph::real_time NO_TIME{};

/*
 * A file. Its clients write, read and punch holes with the truncate_seq and size that they know
 * of; the MDS truncates with a new one, or deletes the objects past the end. A client can be late:
 * what it writes past a newer end must not come back.
 */
struct File {
  Actor& a;
  const uint64_t osize;
  vector<ObjectRef> objects;
  Snaps snaps;                          ///< of the directory tree: the realm
  struct Trunc {
    uint32_t seq = 1;
    uint64_t size = ~0ull;              ///< of the file. ~0: never truncated
  };
  Trunc trunc;
  std::map<uint64_t, Trunc> trunc_at;   ///< of the snapshots
  bool truncating = false;              ///< the MDS does one at a time
  uint64_t size;                        ///< when it grows no trunc changes

  /// What one client knows. A snapshot that was deleted can still be in its context
  struct View {
    Trunc trunc;
    SnapContext snapc;
  };
  View now() const { return {trunc, snaps.snapc}; }

  File(Actor& a, int count, uint64_t osize, const string& ino = "10000000000")
    : a(a), osize(osize), snaps(a, a.data), size(count * osize) {
    // The layout of a subvolume names one
    const string nspace = a.chance(0.3) ? "fsvolumens_" + a.text(4) : "";
    for (int i = 0; i < count; ++i) {
      objects.push_back(a.object(fmt::format("{}.{:08x}", ino, i), nspace));
    }
  }
  Awaitable<> snapshot() {
    if (auto s = co_await snaps.create()) {
      trunc_at[*s] = trunc;
    }
  }
  /// The end of the file as one object sees it
  uint64_t in_object(const Trunc& t, uint64_t n) const {
    if (t.size == ~0ull) {
      return t.size;
    }
    return t.size <= n * osize ? 0 : std::min(t.size - n * osize, osize);
  }
  void range(uint64_t *off, uint64_t *len) {
    const uint64_t unit = a.pick({1ul, 512ul, 4096ul, 4096ul, 65536ul});
    *off = a.rand(0, osize / unit - 1) * unit;
    *len = std::min<uint64_t>(unit == 1 ? a.rand(1, 10000) : a.pick({1, 2, 8, 16}) * unit,
                              osize - *off);
  }
};

const char *write_shape(const File& f, const File::Trunc& t, int extents)
{
  if (t.size == ~0ull) {
    return extents > 1 ? "write-extents" : "write-trunc-raw";
  }
  return t.seq < f.trunc.seq ? "write-truncseq-old" : "write-truncseq-new";
}

Awaitable<> file_write(File& f, Client& c, const File::View& known)
{
  Actor& a = f.a;
  const auto& view = known.trunc;
  const SendOptions options{.snapc = known.snapc};
  const int n = a.rand(0, f.objects.size() - 1);
  auto o = f.objects[n];
  const uint64_t end = f.in_object(view, n);
  uint64_t off = 0, len = 0;
  WOp op;
  const char *shape;
  switch (a.rand(0, 9)) {
  case 0: {
    // All dirty extents of an object at once, from the lowest to the highest and with holes in
    // between. The kernel has pages, at most 16 ops, and a hint when it is mounted with
    // compression_hint; ObjectCacher has bytes.
    const bool kernel = a.chance(0.7), hint = kernel && a.chance(0.4);
    const uint64_t unit = kernel ? 4096 : 1;
    const uint64_t longest = a.pick({4096, 16384}) / unit;
    const int max = a.rand(2, hint ? 15 : 16);
    int extents = 0;
    for (uint64_t next = a.rand(0, f.osize / unit / 8) * unit; extents < max && next < f.osize;
         ++extents) {
      off = next;
      len = std::min(a.rand(1, longest) * unit, f.osize - off);
      op.write(off, a.data_of(len));
      op.truncated(view.seq, end);
      next = off + len + a.rand(1, longest) * unit;
    }
    shape = write_shape(f, view, extents);
    if (hint) {
      op.set_alloc_hint2(0, 0, a.pick({int(librados::ALLOC_HINT_FLAG_COMPRESSIBLE),
                                       int(librados::ALLOC_HINT_FLAG_INCOMPRESSIBLE)}));
      shape = view.size == ~0ull ? "write-extents-trailing-hint" : shape;
    }
    break;
  }
  case 1: {
    // fscrypt: read the blocks at both ends, change, and write if nobody else did
    const uint64_t block = 4096;
    f.range(&off, &len);
    const uint64_t start = off / block * block;
    const uint64_t stop = std::min(f.osize, (off + len + block - 1) / block * block);
    ROp r;
    r.sparse_read(start, block, nullptr, nullptr, nullptr);
    r.truncated(view.seq, end);
    r.sparse_read(stop - block, block, nullptr, nullptr, nullptr);
    r.truncated(view.seq, end);
    auto reply = co_await a.r.read(c, o, "sparse-read-two-edges", std::move(r));
    if (reply.rc == -ENOENT) {
      op.create(true);
      shape = "create-write";
    } else if (reply && reply.version) {
      op.assert_version(reply.version);
      shape = "assert-ver-write";
    } else {
      co_return;
    }
    op.write(start, a.data_of(stop - start));
    op.truncated(view.seq, end);
    break;
  }
  case 2: {
    // Inline data goes to the first object, once
    if (n != 0) {
      co_return;
    }
    WOp create;
    create.create(false);
    Pipeline p(a.r);
    p.add(a.r.write(c, o, "create-any", std::move(create), options));
    if (a.chance(0.5)) {
      co_await p.wait();        // the kernel client does, the other one does not
    }
    const uint64_t version = a.rand(1, 5);
    bufferlist v = a.bl(std::to_string(version));
    op.cmpxattr("inline_version", LIBRADOS_CMPXATTR_OP_GT, version);
    op.write(0, a.data_of(a.rand(0, 2048)));
    op.truncated(view.seq, end);
    op.setxattr("inline_version", v);
    p.add(a.r.write(c, o, "uninline-write", std::move(op), options));
    co_await p.wait();
    co_return;
  }
  default:
    f.range(&off, &len);
    op.write(off, a.data_of(len));
    op.truncated(view.seq, end);
    shape = write_shape(f, view, 1);
    break;
  }
  f.size = std::max(f.size, n * f.osize + off + len);
  co_await a.r.write(c, o, shape, std::move(op), options);
}

Awaitable<> file_read(File& f, Client& c, File::Trunc view)
{
  Actor& a = f.a;
  const int n = a.rand(0, f.objects.size() - 1);
  uint64_t off, len;
  f.range(&off, &len);
  SendOptions options;
  if (!f.snaps.live.empty() && a.chance(0.25)) {
    const uint64_t snap = a.pick(f.snaps.live);
    options.snap = snap;
    view = f.trunc_at[snap];
  }
  if (a.chance(0.1)) {
    options.flags = a.pick({int(librados::OPERATION_BALANCE_READS),
                            int(librados::OPERATION_LOCALIZE_READS)});
  }
  const uint64_t end = f.in_object(view, n);
  ROp op;
  if (a.chance(0.6)) {
    op.read(off, len, nullptr, nullptr);
  } else {
    op.sparse_read(off, len, nullptr, nullptr, nullptr);
  }
  op.truncated(view.seq, end);
  co_await a.r.read(c, f.objects[n],
                    end == ~0ull ? "read-trunc-raw" : end ? "read-trunc" : "read-trunc-zero",
                    std::move(op), options);
}

/// MDCache::truncate_inode: Filer::truncate, on all objects from the new end to the old one
Awaitable<> file_truncate(File& f, Client& mds)
{
  Actor& a = f.a;
  const uint64_t max = f.objects.size() * f.osize;
  if (f.truncating) {
    co_return;
  }
  if (!f.size || a.chance(0.2)) {
    f.size = std::min<uint64_t>(max, f.size + a.rand(1, 2 * f.osize));  // only the MDS knows
    co_return;
  }
  const uint64_t old = std::exchange(
    f.size, a.chance(0.3) ? a.rand(0, (f.size - 1) / f.osize) * f.osize : a.rand(0, f.size - 1));
  // An encrypted file has a whole number of blocks
  constexpr uint64_t block = 4096;
  const uint64_t last = f.size / block * block;
  const bool encrypted = last + block <= old && a.chance(0.2);
  uint64_t until = old;
  if (encrypted) {
    f.size = last + block;
    until = std::min(max, old + block);
  }
  f.truncating = true;
  f.trunc.size = f.size;
  ++f.trunc.seq;
  const File::Trunc t = f.trunc;
  if (encrypted) {
    // The client has encrypted the last one again. The MDS writes it, but not as a client
    WOp op;
    op.write(last % f.osize, a.data_of(block));
    op.truncated(0, 0);
    co_await a.r.write(mds, f.objects[last / f.osize], "mds-fscrypt-last-block", std::move(op),
                       SendOptions{.snapc = f.snaps.snapc, .flags = MDS, .mtime = NO_TIME});
  }
  for (int again = a.chance(0.1) ? 2 : 1; again > 0; --again) {         // the MDS died in between
    Pipeline p(a.r);
    for (uint64_t n = t.size / f.osize; n * f.osize < until; ++n) {
      WOp op;
      op.raw().add_op(CEPH_OSD_OP_TRIMTRUNC);
      op.truncated(t.seq, f.in_object(t, n));
      p.add(a.r.write(mds, f.objects[n], "trimtrunc", std::move(op),
                      SendOptions{.snapc = f.snaps.snapc, .flags = MDS, .mtime = NO_TIME}));
    }
    co_await p.wait();
  }
  f.truncating = false;
}

/// fallocate, and objects that all of a hole covers
Awaitable<> file_punch(File& f, Client& c, const SnapContext& snapc)
{
  Actor& a = f.a;
  const SendOptions options{.snapc = snapc};
  const int n = a.rand(0, f.objects.size() - 1);
  auto o = f.objects[n];
  WOp op;
  uint64_t off, len;
  switch (a.rand(0, 3)) {
  case 0:
    if (n == 0) {
      op.truncate(0);           // it has the backtrace
      co_await a.r.write(c, o, "truncate-0", std::move(op), options);
    } else {
      op.remove();
      co_await a.r.write(c, o, "delete", std::move(op), options);
    }
    break;
  case 1:
    op.zero(0, f.osize);
    co_await a.r.write(c, o, "zero-whole", std::move(op), options);
    break;
  default:
    f.range(&off, &len);
    op.zero(off, len);
    co_await a.r.write(c, o, "zero-range", std::move(op), options);
    break;
  }
}

Awaitable<> backtrace(File& f, Client& mds)
{
  // Without a snapshot context, also when the object has clones
  Actor& a = f.a;
  WOp op;
  op.create(false);
  op.setxattr("parent", a.bl(a.text(a.rand(50, 300))));
  if (a.chance(0.7)) {
    op.setxattr("layout", a.bl(a.text(30)));
  }
  if (a.chance(0.1)) {
    op.setxattr("symlink", a.bl(a.text(100)));
  }
  co_await a.r.write(mds, f.objects[0], "mds-backtrace-store", std::move(op),
                     SendOptions{.flags = MDS});
  if (a.chance(0.5)) {
    ROp r;
    r.getxattr("parent", nullptr, nullptr);
    co_await a.r.read(mds, f.objects[0], "getxattr", std::move(r), SendOptions{.flags = MDS});
  }
}

/*
 * RecoveryQueue: a client is gone that had the file open, and the MDS looks for its size and mtime.
 * Filer::probe goes from the last object to the first, one period at a time: that is one object, or
 * one of each stripe. It must see what the client has written.
 */
Awaitable<> file_recover(File& f, Client& mds)
{
  Actor& a = f.a;
  SendOptions options{.flags = MDS | librados::OPERATION_ORDER_READS_WRITES};
  if (!f.snaps.live.empty() && a.chance(0.3)) {
    options.snap = a.pick(f.snaps.live);
  }
  const int period = a.chance(0.7) ? 1 : a.rand(2, 4);
  for (int n = f.objects.size(); n > 0; ) {
    Pipeline p(a.r);
    for (int i = 0; i < period && n > 0; ++i) {
      ROp r;
      r.stat2(nullptr, nullptr, nullptr);
      p.add(a.r.read(mds, f.objects[--n], "stat-rwordered", std::move(r), options));
    }
    co_await p.wait();
  }
}

/// PurgeQueue, after an unlink: no client uses the file any more. Snapshots of it stay
Awaitable<> file_purge(File& f, Client& mds)
{
  Pipeline p(f.a.r);
  for (int again = f.a.chance(0.1) ? 2 : 1; again > 0; --again) {       // the MDS died in between
    for (auto& o : f.objects) {
      WOp op;
      op.remove();
      p.add(f.a.r.write(mds, o, "mds-purge-file-delete", std::move(op),
                        SendOptions{.snapc = f.snaps.snapc, .flags = MDS}));
    }
  }
  co_await p.wait();
  if (f.a.chance(0.2)) {
    co_await backtrace(f, mds);         // it was late
  }
}

Awaitable<> cephfs_file(Actor& a)
{
  File f(a, a.rand(1, 5), a.pick({65536ul, 262144ul, 1048576ul}));
  Client& mds = a.client();
  std::map<Client*, File::View> views;
  Step step = [&] (Client& c) -> Awaitable<> {
    auto& view = views[&c];
    if (a.chance(0.8)) {
      view = f.now();
    }
    const File::View v = view;
    switch (a.rand(0, 28)) {
    case 28: co_await file_recover(f, mds); break;
    case 0: case 1: co_await file_truncate(f, mds); break;
    case 2: case 3: co_await file_punch(f, c, v.snapc); break;
    case 4: co_await backtrace(f, mds); break;
    case 5:
      if (f.snaps.live.size() < 4 && a.chance(0.7)) {
        co_await f.snapshot();
      } else if (!f.snaps.live.empty()) {
        co_await f.snaps.remove(a.rand(0, f.snaps.live.size() - 1), f.objects);
      }
      break;
    case 6: {
      // Can this client write to the pool at all?
      WOp op;
      op.create(true);
      co_await a.r.write(c, a.pick(f.objects), "create-excl", std::move(op));
      ROp r;
      r.stat2(nullptr, nullptr, nullptr);
      co_await a.r.read(c, a.pick(f.objects), "stat-plain", std::move(r));
      break;
    }
    case 7: {
      ROp r;
      r.list_snaps(nullptr, nullptr);
      co_await a.r.read(mds, a.pick(f.objects), "list-snaps", std::move(r),
                         SendOptions{.snap = CEPH_SNAPDIR, .flags = MDS});
      break;
    }
    case 8: case 9: case 10: case 11: case 12: case 13: case 14: case 15:
      co_await file_read(f, c, v.trunc);
      break;
    default:
      co_await file_write(f, c, v);
      break;
    }
  };
  co_await crowd(a, a.rand(1, 6), a.rand(50, 250), step);
  if (a.chance(0.5)) {
    co_await file_purge(f, mds);
  }
  co_await f.snaps.remove_all(f.objects);
  co_await retire_all(a, f.objects, f.snaps.snapc);
}

/*
 * copy_file_range() of the kernel client: whole objects of a file, or of a snapshot of it, to
 * another, one after the other. It takes capabilities for both files, but others that have some
 * for the source still send what they had, and a snapshot context is not sent.
 */
Awaitable<> cephfs_copy(Actor& a)
{
  const uint64_t osize = a.pick({65536ul, 262144ul, 2097152ul});
  File from(a, 2, osize), to(a, 2, osize, "20000000000");
  int copying = 0;
  Event copied(a.r.context());
  auto copy = [&] (Client& c) -> Awaitable<> {
    const uint64_t snap = from.snaps.live.empty() || a.chance(0.6) ? uint64_t(CEPH_NOSNAP)
      : a.pick(from.snaps.live);
    for (size_t n = a.rand(0, 1); n < to.objects.size(); ++n) {
      auto& src = *from.objects[n];
      WOp op;
      // The size of the file, also when that is not in this object
      op.raw().copy_from2(object_t(src.name), snap,
                          object_locator_t(a.data.id, src.nspace, src.locator), 0,
                          CEPH_OSD_COPY_FROM_FLAG_TRUNCATE_SEQ, to.trunc.seq, to.trunc.size,
                          CEPH_OSD_OP_FLAG_FADVISE_SEQUENTIAL | CEPH_OSD_OP_FLAG_FADVISE_NOCACHE);
      op.op_flags(CEPH_OSD_OP_FLAG_FADVISE_SEQUENTIAL | CEPH_OSD_OP_FLAG_FADVISE_DONTNEED);
      ++copying;
      const auto r = co_await a.r.copy(c, to.objects[n], from.objects[n], "copy-from2",
                                       std::move(op));
      --copying;
      copied.notify();
      if (!r) {
        break;                  // it reads and writes the rest
      }
    }
  };
  Step step = [&] (Client& c) -> Awaitable<> {
    switch (a.rand(0, 15)) {
    case 0: case 1: case 2: co_await copy(c); break;
    case 3: co_await file_truncate(from, c); break;
    case 4:
      // The client has the capabilities for both files until its copy is done
      while (copying) {
        co_await copied.wait();
      }
      co_await file_truncate(to, c);
      break;
    case 5:
      if (from.snaps.live.size() < 3 && a.chance(0.7)) {
        co_await from.snapshot();
      } else if (!from.snaps.live.empty()) {
        co_await from.snaps.remove(0, from.objects);
      }
      break;
    case 6:
      if (to.snaps.live.size() < 2) {
        co_await to.snapshot();
      } else {
        co_await to.snaps.remove(0, to.objects);
      }
      break;
    case 7: case 8: case 9: co_await file_write(from, c, from.now()); break;
    case 10: case 11: case 12: co_await file_write(to, c, to.now()); break;
    default: co_await file_read(to, c, to.trunc); break;
    }
  };
  co_await crowd(a, a.rand(1, 4), a.rand(20, 100), step);
  for (auto f : {&from, &to}) {
    co_await f->snaps.remove_all(f->objects);
    co_await retire_all(a, f->objects, f->snaps.snapc);
  }
}

/*
 * Directories: CDir::_omap_commit and _omap_fetch, with many commits in flight for different
 * directories and in order for one. Fragments are split and merged.
 */
struct Dir {
  std::set<string> keys;                ///< dentries that were committed, or are about to be
  int version = 0;
};

Awaitable<> cephfs_dir(Actor& a)
{
  const int count = a.rand(1, 3);
  const SendOptions mds{.flags = MDS};
  vector<ObjectRef> frags;
  for (int i = 0; i < 4; ++i) {
    frags.push_back(a.meta_object(
      fmt::format("100000000{:02x}.{}", i, i ? "01000000" : "00000000")));
  }
  std::map<ObjectRef, Dir> dirs;
  auto dentry = [&] (Dir& d) {
    return d.keys.empty() || a.chance(0.5) ? "name" + std::to_string(a.rand(0, 200)) + "_head"
      : *std::next(d.keys.begin(), a.rand(0, d.keys.size() - 1));
  };
  auto commit = [&] (Client& c, ObjectRef o, bool full, bool fresh) -> Awaitable<> {
    Dir& d = dirs[o];
    // Up to a size that fits in one op; they are sent without waiting
    Pipeline p(a.r);
    for (int ops = a.chance(0.1) ? a.rand(2, 4) : 1; ops > 0; --ops) {
      std::map<string, bufferlist> set;
      std::set<string> rm;
      for (int i = a.chance(0.1) ? a.rand(100, 500) : a.rand(0, 8); i > 0; --i) {
        const string k = dentry(d);
        if (a.chance(0.75)) {
          set[k] = a.bl(a.text(a.rand(100, a.chance(0.05) ? 4000 : 600)));
          rm.erase(k);
          d.keys.insert(k);
        } else if (!set.contains(k)) {
          rm.insert(k);
          d.keys.erase(k);
        }
      }
      WOp op;
      if (!fresh) {
        op.assert_exists();
      }
      const bool header = ops == 1 && full;
      if (header) {
        op.omap_set_header(a.bl("fnode" + std::to_string(++d.version) + a.text(100)));
      }
      if (!set.empty()) {
        op.omap_set(set);
      }
      if (!rm.empty()) {
        op.omap_rm_keys(rm);
      }
      if (!header && set.empty() && rm.empty()) {
        continue;
      }
      p.add(a.r.write(c, o, header ? "mds-dir-commit-full" : "mds-dir-commit-partial",
                      std::move(op), mds));
    }
    co_await p.wait();
  };
  Step step = [&] (Client& c) -> Awaitable<> {
    auto o = frags[a.rand(0, count)];
    switch (a.rand(0, 11)) {
    case 0: {
      WOp op;
      op.create(false);
      op.setxattr("parent", a.bl(a.text(100)));
      op.setxattr("layout", a.bl(a.text(20)));
      co_await a.r.write(c, o, "mds-backtrace-store", std::move(op),
                         mds);
      break;
    }
    case 1: {
      // split and merge
      co_await commit(c, frags[2], true, true);
      co_await commit(c, frags[3], true, true);
      if (o == frags[0]) {
        WOp op;
        op.truncate(0);
        op.omap_clear();
        co_await a.r.write(c, o, "mds-frag-root-orphan", std::move(op),
                         mds);
      } else {
        WOp op;
        op.remove();
        co_await a.r.write(c, o, "delete", std::move(op),
                         mds);
      }
      dirs[o].keys.clear();
      break;
    }
    case 2: {
      // Fetch some dentries
      Dir& d = dirs[o];
      std::set<string> keys;
      for (int i = a.rand(1, 10); i > 0; --i) {
        keys.insert(dentry(d));
      }
      ROp r;
      r.omap_get_header(nullptr, nullptr);
      r.omap_get_vals_by_keys(keys, nullptr, nullptr);
      if (a.chance(0.5)) {
        r.getxattr("parent", nullptr, nullptr);
        r.set_op_flags2(librados::OP_FAILOK);
      }
      co_await a.r.read(c, o, "omap-header-bykeys-xattr", std::move(r), mds);
      break;
    }
    case 3: case 4: {
      // Fetch all, in pages
      ROp r;
      const uint64_t page = a.pick({3ul, 50ul, 1000ul});
      r.omap_get_header(nullptr, nullptr);
      r.omap_get_vals2("", page, nullptr, nullptr, nullptr);
      const bool scrub = a.chance(0.5);
      if (scrub) {
        r.getxattr("parent", nullptr, nullptr);
        r.set_op_flags2(librados::OP_FAILOK);
      }
      auto reply = co_await a.r.read(c, o, scrub ? "omap-header-vals-xattr" : "omap-header-vals",
                                     std::move(r), mds);
      for (int i = 0; i < 20 && reply; ++i) {
        auto page_of = reply.get<std::map<string, bufferlist>>(i ? 0 : 1);
        if (!page_of || page_of->size() < page) {
          break;
        }
        ROp more;
        more.omap_get_vals2(page_of->rbegin()->first, page, nullptr, nullptr, nullptr);
        reply = co_await a.r.read(c, o, "omap-get-vals", std::move(more), mds);
      }
      break;
    }
    default:
      co_await commit(c, o, a.chance(0.5), a.chance(0.6));
      break;
    }
  };
  co_await crowd(a, a.rand(1, 6), a.rand(50, 250), step);
  co_await retire_all(a, frags);
}

/// Tables of the MDS: sessions, and those that are plain data
Awaitable<> cephfs_tables(Actor& a)
{
  const auto sessions = a.meta_object("mds0_sessionmap"), inotable = a.meta_object("mds0_inotable"),
    pointer = a.meta_object("400.00000000");
  vector<ObjectRef> all{sessions, inotable, pointer};
  const SendOptions mds{.flags = MDS};
  uint64_t version = 0;
  auto keys = [&] (int max, int size) {
    std::map<string, bufferlist> kv;
    for (int i = a.rand(1, max); i > 0; --i) {
      kv["client." + std::to_string(4100 + a.rand(0, 60))] = a.bl(a.text(size));
    }
    return kv;
  };
  // A session is either new or gone
  auto gone = [&] (const std::map<string, bufferlist>& set) {
    std::set<string> k;
    for (int i = a.rand(1, 6); i > 0; --i) {
      const auto key = "client." + std::to_string(4100 + a.rand(0, 60));
      if (!set.contains(key)) {
        k.insert(key);
      }
    }
    return k;
  };
  Step step = [&] (Client& c) -> Awaitable<> {
    WOp op;
    switch (a.rand(0, 10)) {
    case 10: {
      // SessionMap::save_if_dirty(): only sessions, in as many ops as it takes. A full save may
      // still be on its way
      Pipeline p(a.r);
      for (int i = a.rand(1, 4); i > 0; --i) {
        WOp some;
        some.omap_set(keys(10, 300));
        p.add(a.r.write(c, sessions, "omap-set", std::move(some), mds));
      }
      co_await p.wait();
      break;
    }
    case 0: case 1: case 2: {
      op.omap_set_header(a.bl(std::to_string(++version)));
      const bool convert = a.chance(0.05);
      if (convert) {
        op.truncate(0);         // was data before
      }
      std::map<string, bufferlist> set;
      if (a.chance(0.9)) {
        set = keys(10, 300);
        op.omap_set(set);
      }
      if (const auto rm = gone(set); !rm.empty() && a.chance(0.5)) {
        op.omap_rm_keys(rm);
      }
      co_await a.r.write(c, sessions, convert ? "mds-session-save-convert" : "mds-session-save",
                         std::move(op), mds);
      break;
    }
    case 3: {
      ROp r;
      r.omap_get_header(nullptr, nullptr);
      r.omap_get_vals2("", a.pick({5, 1000}), nullptr, nullptr, nullptr);
      co_await a.r.read(c, sessions, "omap-header-vals", std::move(r), mds);
      break;
    }
    case 4:
      if (a.chance(0.3)) {
        op.omap_clear();
        op.set_op_flags2(librados::OP_FAILOK);
        op.omap_set_header(a.bl("0"));
        co_await a.r.write(c, sessions, "tool-session-reset", std::move(op));
      }
      break;
    case 5: case 6: {
      auto o = a.pick({inotable, pointer});
      op.write_full(a.data_of(a.rand(1, 10000)));
      co_await a.r.write(c, o, "writefull", std::move(op), mds);
      break;
    }
    case 7: {
      auto o = a.pick({inotable, pointer});
      ROp r;
      r.read(0, 0, nullptr, nullptr);
      co_await a.r.read(c, o, "read-whole", std::move(r), mds);
      break;
    }
    case 8: {
      // cephfs-table-tool, cephfs-data-scan
      ROp r;
      r.omap_get_header(nullptr, nullptr);
      auto reply = co_await a.r.read(c, sessions, "omap-get-header", std::move(r));
      if (reply) {
        op.assert_version(reply.version);
        op.omap_set_header(a.bl("tool"));
        co_await a.r.write(c, sessions, "assert-ver-omap-header", std::move(op));
      } else {
        op.create(true);
        op.omap_set_header(a.bl("new"));
        co_await a.r.write(c, sessions, "create-omap-header", std::move(op));
      }
      break;
    }
    default:
      if (a.chance(0.2)) {
        op.remove();
        co_await a.r.write(c, a.pick(all), "delete", std::move(op));
      }
      break;
    }
  };
  co_await crowd(a, a.rand(1, 5), a.rand(40, 200), step);
  co_await retire_all(a, all);
}

/*
 * OpenFileTable.cc: a map in several objects that has to change as one. What does not fit in one
 * op goes to the objects as a journal first. Once all have it, it is applied and the journal is
 * deleted. When the MDS dies in between, the next one finishes that, or drops the journal.
 */
struct OpenFiles {
  enum State : uint8_t { NONE, START, FINISH };
  struct Update {
    std::map<string, bufferlist> set;
    std::set<string> rm;
    size_t size = 0;
  };
  Actor& a;
  const size_t max_items = a.pick({10, 60, 1500});      ///< of an object
  const size_t max_update = a.pick({500, 5000, 100000});        ///< bytes in one op
  vector<ObjectRef> objects;
  std::map<string, unsigned> where;     ///< the object of each key
  unsigned used = 0;
  uint64_t version = 0;
  bool grow = true;
  vector<std::unique_ptr<Pipeline>> late;       ///< of an MDS that is gone

  explicit OpenFiles(Actor& a) : a(a) {}
  ObjectRef object(unsigned n) {
    while (objects.size() <= n) {
      objects.push_back(a.meta_object(fmt::format("mds0_openfiles.{:x}", objects.size())));
    }
    return objects[n];
  }
  void header(WOp& op, State state) const {
    bufferlist h;
    encode(version, h);
    encode(used, h);
    encode(uint8_t(state), h);
    op.omap_set_header(h);
  }
  std::map<unsigned, vector<Update>> changes();
  /// False if the update fitted in one op, and so had no phases
  Awaitable<bool> commit(Client& mds, int priority, int die_in_phase);
  Awaitable<> load(Client& mds);
};

/// What to write to each object
std::map<unsigned, vector<OpenFiles::Update>> OpenFiles::changes()
{
  std::map<unsigned, vector<Update>> parts;
  auto part = [&] (unsigned n, size_t len) -> Update& {
    auto& p = parts[n];
    if (p.empty() || p.back().size >= max_update) {
      p.emplace_back();
    }
    p.back().size += len;
    return p.back();
  };
  vector<size_t> items(used);
  for (auto& [key, n] : where) {
    ++items[n];
  }
  if (a.chance(0.1)) {
    grow = !grow;
  }
  const size_t some = a.chance(0.6) ? a.rand(0, 5) : a.rand(0, max_items * 2);
  for (size_t i = grow ? some / 4 : some; i > 0 && !where.empty(); --i) {
    auto k = where.lower_bound(fmt::format("{:x}", a.rand(1ul << 40, 2ul << 40)));
    if (k == where.end()) {
      k = where.begin();
    }
    if (a.chance(0.3)) {        // it changed
      part(k->second, 100).set[k->first] = a.bl(a.text(80));
    } else if (std::ranges::none_of(parts[k->second],
                                    [&] (auto& p) { return p.set.contains(k->first); })) {
      part(k->second, 20).rm.insert(k->first);
      --items[k->second];
      where.erase(k);
    }
  }
  for (size_t i = grow ? some : some / 4; i > 0; --i) {
    const unsigned n =
      std::ranges::find_if(items, [&] (size_t c) { return c < max_items; }) - items.begin();
    if (n == items.size()) {
      items.push_back(0);
    }
    const string key = fmt::format("{:x}", a.rand(1ul << 40, 2ul << 40));
    if (where.emplace(key, n).second) {
      ++items[n];
      part(n, 100).set[key] = a.bl(a.text(80));
    }
  }
  while (items.size() > 1 && !items.back()) {
    items.pop_back();
  }
  used = std::max<size_t>(items.size(), 1);
  std::erase_if(parts, [] (auto& p) { return p.second.empty(); });
  return parts;
}

Awaitable<bool> OpenFiles::commit(Client& mds, int priority, int die_in_phase)
{
  const SendOptions options{.flags = MDS};
  const unsigned old = used;
  auto parts = changes();
  ++version;
  auto apply = [&] (WOp& op, const Update& u) {
    op.raw().priority = priority;
    if (!u.set.empty()) {
      op.omap_set(u.set);
    }
    if (!u.rm.empty()) {
      op.omap_rm_keys(u.rm);
    }
  };
  if (used == old && (parts.empty() || (parts.size() == 1 && parts.begin()->second.size() == 1))) {
    WOp op;
    header(op, NONE);
    apply(op, parts.empty() ? Update() : parts.begin()->second[0]);
    co_await a.r.write(mds, object(parts.empty() ? 0 : parts.begin()->first), "mds-oft-commit",
                       std::move(op), options);
    co_return false;
  }

  auto p = std::make_unique<Pipeline>(a.r);
  for (auto& [n, updates] : parts) {
    for (unsigned i = 0; i < updates.size(); ++i) {
      WOp op;
      op.raw().priority = priority;
      if (i == 0) {
        if (n >= old) {
          op.omap_clear();
          op.set_op_flags2(librados::OP_FAILOK);
        }
        header(op, START);
      }
      std::map<string, bufferlist> journal;
      auto& v = journal[fmt::format("_journal.{:x}", i)];
      encode(version, v);
      encode(updates[i].set, v);
      encode(updates[i].rm, v);
      op.omap_set(journal);
      p->add(a.r.write(mds, object(n), "mds-oft-journal", std::move(op), options));
    }
  }
  if (die_in_phase == 1) {
    co_await a.r.blocklist(mds);
    late.push_back(std::move(p));
    co_return true;
  }
  co_await p->wait();
  if (die_in_phase == 2) {
    co_return true;
  }

  const bool unwritten = !old && !parts.contains(0);    // the first object, and it has no journal
  if (!parts.contains(0) && used != old) {
    parts[0].emplace_back();
  }
  const State state = parts.size() == 1 && !parts.begin()->second[0].size ? NONE : FINISH;
  for (auto& [n, updates] : parts) {
    for (unsigned i = 0; i < updates.size(); ++i) {
      auto& u = updates[i];
      WOp op;
      if (i == 0) {
        if (n == 0 && unwritten) {
          op.omap_clear();
          op.set_op_flags2(librados::OP_FAILOK);
        }
        header(op, state);
      }
      if (i + 1 == updates.size() && u.size) {
        for (unsigned k = 0; k <= i; ++k) {
          u.rm.insert(fmt::format("_journal.{:x}", k));
        }
      }
      apply(op, u);
      p->add(a.r.write(mds, object(n), "mds-oft-apply", std::move(op), options));
    }
  }
  if (die_in_phase == 3) {
    co_await a.r.blocklist(mds);
    late.push_back(std::move(p));
  } else {
    co_await p->wait();
  }
  co_return true;
}

/// A new MDS reads all, and finishes or drops what the old one had begun
Awaitable<> OpenFiles::load(Client& mds)
{
  const SendOptions options{.flags = MDS};
  State state = NONE;
  std::map<unsigned, std::map<string, bufferlist>> journals;
  where.clear();
  used = 1;
  version = 0;
  for (unsigned n = 0; n < used; ++n) {
    string last;
    for (bool first = true, more = true; more; first = false) {
      ROp r;
      if (first) {
        r.omap_get_header(nullptr, nullptr);
      }
      r.omap_get_vals2(last, uint64_t(-1), nullptr, nullptr, nullptr);
      auto reply = co_await a.r.read(mds, object(n), "mds-oft-load", std::move(r), options);
      auto page = reply.get<OmapPage>(first ? 1 : 0);
      if (!page) {              // start with an empty one
        used = 0;
        where.clear();
        co_return;
      }
      if (first && reply.outs[0].length()) {
        uint64_t v;
        unsigned count;
        uint8_t st;
        auto p = reply.outs[0].cbegin();
        decode(v, p);
        decode(count, p);
        decode(st, p);
        if (v > version || (v == version && st > state)) {
          state = State(st);
        }
        version = std::max(version, v);
        used = std::max(used, count);
      }
      for (auto& [k, v] : page->vals) {
        if (k.starts_with("_journal.")) {
          journals[n][k] = v;
        } else {
          where[k] = n;
        }
        last = k;
      }
      more = page->more && !page->vals.empty();
    }
  }
  Pipeline p(a.r);
  for (auto& [n, journal] : journals) {
    std::set<string> done;
    for (auto& [k, v] : journal) {
      done.insert(k);
      if (state != FINISH) {
        continue;
      }
      uint64_t of;
      Update u;
      auto it = v.cbegin();
      decode(of, it);
      decode(u.set, it);
      decode(u.rm, it);
      if (of != version) {
        continue;
      }
      WOp op;
      op.raw().priority = CEPH_MSG_PRIO_HIGH;
      if (!u.set.empty()) {
        op.omap_set(u.set);
      }
      if (!u.rm.empty()) {
        op.omap_rm_keys(u.rm);
      }
      for (auto& [key, value] : u.set) {
        where[key] = n;
      }
      for (auto& key : u.rm) {
        where.erase(key);
      }
      p.add(a.r.write(mds, object(n), "mds-oft-replay", std::move(op), options));
    }
    WOp op;
    op.raw().priority = CEPH_MSG_PRIO_HIGH;
    header(op, state == FINISH ? FINISH : NONE);
    op.omap_rm_keys(done);
    p.add(a.r.write(mds, object(n), "mds-oft-replay", std::move(op), options));
  }
  co_await p.wait();
}

Awaitable<> cephfs_open_files(Actor& a)
{
  OpenFiles t(a);
  int fences = a.chance(0.4) ? a.rand(1, 2) : 0;
  for (int lives = a.rand(1, 4); lives > 0 && !a.r.stopping(); --lives) {
    Client *mds = &a.client();
    const bool fence = fences > 0 && lives > 1;
    if (fence) {
      std::shared_ptr<Client> victim = co_await a.r.extra_client();
      if (!victim) {
        break;
      }
      a.keep(victim);
      mds = victim.get();
      --fences;
    }
    co_await t.load(*mds);
    for (int commits = a.rand(3, 25); commits > 0 && !a.r.stopping(); --commits) {
      const int priority =
        a.pick({0, CEPH_MSG_PRIO_LOW, CEPH_MSG_PRIO_DEFAULT, CEPH_MSG_PRIO_HIGH});
      const bool last = commits == 1 && lives > 1;
      const int phase = !last ? 0 : fence ? a.pick({1, 3}) : 2;
      bool died = false;
      do {
        died = co_await t.commit(*mds, priority, phase);
      } while (phase && !died && !a.r.stopping());
    }
  }
  for (auto& p : t.late) {
    co_await p->wait();
  }
  co_await retire_all(a, t.objects);
}

/*
 * The journal: osdc/Journaler.cc. An MDS appends to it and does not wait: meanwhile it writes the
 * head, deletes old objects, and deletes or zeroes what may be left from earlier in those ahead.
 * A standby follows. When the MDS dies another one has it blocklisted, looks for the end from
 * where the head says it is, and goes on there. Nothing the old one sent may arrive after that.
 */
struct Journal {
  Actor& a;
  const uint64_t osize = a.pick({65536ul, 262144ul});
  const ObjectRef head = a.meta_object("200.00000000");
  const ObjectRef dirfrag = a.meta_object("10000000000.00000000");      ///< of the same MDS
  std::map<uint64_t, ObjectRef> objects;
  bool closed = false;

  struct Pos {
    uint64_t trimmed = 0, expire = 0, end = 0;
  };

  explicit Journal(Actor& a) : a(a) {}
  ObjectRef object(uint64_t n) {
    auto& o = objects[n];
    if (!o) {
      o = a.meta_object(fmt::format("200.{:08x}", n + 1));
    }
    return o;
  }
  /// Journaler::recover and reread_head, Filer::probe
  Awaitable<Pos> find_end(Client& mds, uint64_t from);
  Awaitable<> replay(Client& mds, uint64_t from, uint64_t to);
  Awaitable<> follow(Client& mds);
};

Awaitable<Journal::Pos> Journal::find_end(Client& mds, uint64_t from)
{
  Pos pos;
  ROp h;
  h.read(0, 0, nullptr, nullptr);
  auto reply = co_await a.r.read(mds, head, "read-whole", std::move(h), SendOptions{.flags = MDS});
  if (reply && reply.outs[0].length()) {
    auto p = reply.outs[0].cbegin();
    decode(pos.trimmed, p);
    decode(pos.expire, p);
    decode(pos.end, p);
  }
  pos.end = std::max(pos.end, from);
  for (uint64_t n = pos.end / osize; ; ++n) {
    ROp r;
    r.stat2(nullptr, nullptr, nullptr);
    auto stat = co_await a.r.read(
      mds, object(n), "stat-rwordered", std::move(r),
      SendOptions{.flags = MDS | librados::OPERATION_ORDER_READS_WRITES});
    const uint64_t size = stat.get<uint64_t>(0).value_or(0);
    pos.end = std::max(pos.end, n * osize + size);
    if (size < osize) {
      break;
    }
  }
  co_return pos;
}

Awaitable<> Journal::replay(Client& mds, uint64_t from, uint64_t to)
{
  Pipeline p(a.r);
  while (from < to) {
    const uint64_t off = from % osize, len = std::min(osize - off, to - from);
    ROp r;
    r.read(off, len, nullptr, nullptr);
    r.set_op_flags2(LIBRADOS_OP_FLAG_FADVISE_DONTNEED);
    p.add(a.r.read(mds, object(from / osize), "read-fadvise", std::move(r),
                   SendOptions{.flags = MDS}));
    from += len;
  }
  co_await p.wait();
}

/// standby-replay
Awaitable<> Journal::follow(Client& mds)
{
  uint64_t at = 0;
  while (!closed && !a.r.stopping()) {
    const Pos pos = co_await find_end(mds, at);
    co_await replay(mds, std::max(at, pos.expire), pos.end);
    at = pos.end;
    co_await a.r.sleep(std::chrono::milliseconds(a.rand(1, 50)));
  }
}

/// The MDS that writes it
struct JournalWriter {
  Journal& j;
  Actor& a = j.a;
  Client& mds;
  Group g{a.r};
  Event replied{a.r.context()};
  const bool dontneed;                  ///< unless there is a standby-replay
  uint64_t trimmed, expire, write;
  uint64_t committed;                   ///< expire in the head that is on disk
  uint64_t zeroing;                     ///< what is ahead was deleted up to here
  std::multiset<uint64_t> unsafe, unzeroed;     ///< starts of what has no reply yet
  int commits = 0;

  JournalWriter(Journal& j, Client& mds, bool dontneed, Journal::Pos pos)
    : j(j), mds(mds), dontneed(dontneed), trimmed(pos.trimmed), expire(pos.expire), write(pos.end),
      committed(pos.expire), zeroing(pos.end) {}

  uint64_t safe() const { return unsafe.empty() ? write : *unsafe.begin(); }
  Awaitable<> finish(Awaitable<Reply> request, std::multiset<uint64_t> *waiting, uint64_t off) {
    co_await std::move(request);
    if (waiting) {
      waiting->erase(waiting->find(off));
    }
    replied.notify();
  }
  void send(ObjectRef o, const char *shape, WOp op, std::multiset<uint64_t> *waiting = nullptr,
            uint64_t off = 0) {
    if (waiting) {
      waiting->insert(off);
    }
    g.start(finish(a.r.write(mds, std::move(o), shape, std::move(op), SendOptions{.flags = MDS}),
                   waiting, off));
  }
  Awaitable<> write_head(uint64_t expire, uint64_t end) {
    bufferlist h;
    encode(trimmed, h);
    encode(expire, h);
    encode(end, h);
    h.append(a.text(80));
    WOp op;
    op.write_full(h);
    op.op_flags(dontneed ? CEPH_OSD_OP_FLAG_FADVISE_DONTNEED : 0);
    if (co_await a.r.write(mds, j.head, "writefull", std::move(op), SendOptions{.flags = MDS})) {
      committed = std::max(committed, expire);
    }
  }
  void prezero() {
    const uint64_t to = (write / j.osize + 3) * j.osize;
    while (zeroing < to) {
      const uint64_t off = zeroing % j.osize;
      WOp op;
      if (off) {
        op.zero(off, j.osize - off);
      } else {
        op.remove();
      }
      send(j.object(zeroing / j.osize), off ? "zero-range" : "delete", std::move(op), &unzeroed,
           zeroing);
      zeroing += j.osize - off;
    }
  }
  Awaitable<> append(uint64_t len) {
    prezero();
    const uint64_t end = write + len;
    while ((unzeroed.empty() ? zeroing : *unzeroed.begin()) < end) {
      co_await replied.wait();
    }
    while (write < end) {
      const uint64_t off = write % j.osize, part = std::min(end - write, j.osize - off);
      WOp op;
      op.write(off, a.data_of(part));
      op.truncated(0, 0);
      op.op_flags(dontneed ? CEPH_OSD_OP_FLAG_FADVISE_DONTNEED : 0);
      send(j.object(write / j.osize), "write-range", std::move(op), &unsafe, write);
      write += part;
    }
  }
  void trim() {
    for (; trimmed + j.osize <= committed; trimmed += j.osize) {
      WOp op;
      op.remove();
      send(j.object(trimmed / j.osize), "delete", std::move(op));
    }
  }
  void commit_dirfrag() {
    std::map<string, bufferlist> set;
    for (int i = a.rand(1, 5); i > 0; --i) {
      set[fmt::format("name{}_head", a.rand(0, 30))] = a.bl(a.text(300));
    }
    WOp op;
    op.omap_set_header(a.bl(fmt::format("fnode{}", ++commits)));
    op.omap_set(set);
    send(j.dirfrag, "mds-dir-commit-full", std::move(op));
  }
  /// stop: after these steps it goes on, slowly, until this is set
  Awaitable<> run(int steps, const bool *stop = nullptr) {
    g.start(write_head(expire, safe()));
    for (; !a.r.stopping() && (steps > 0 || (stop && !*stop)); --steps) {
      switch (a.rand(0, 12)) {
      case 0: case 1:
        expire += a.rand(0, safe() - expire);
        g.start(write_head(expire, safe()));
        break;
      case 2: trim(); break;
      case 3: commit_dirfrag(); break;
      default: {
        const uint64_t max = a.pick({500ul, 20000ul, 2 * j.osize});
        co_await append(a.rand(1, max));
        break;
      }
      }
      while (unsafe.size() > 12) {
        co_await replied.wait();
      }
      const bool slow = steps <= 0 || mds.fenced_at;
      if (slow || a.chance(0.2)) {
        co_await a.r.sleep(std::chrono::milliseconds(a.rand(1, slow ? 30 : 10)));
      }
    }
  }
};

Awaitable<> cephfs_journal(Actor& a)
{
  Journal j(a);
  Group standby(a.r);
  const bool followed = a.chance(0.5);
  if (followed) {
    standby.start(j.follow(a.client()));
  }
  vector<std::unique_ptr<JournalWriter>> writers;
  Group old(a.r);
  std::deque<bool> replaced;            // for each that was blocklisted
  for (int lives = a.rand(1, 3); lives > 0 && !a.r.stopping(); --lives) {
    Client *mds = &a.client();
    if (lives > 1) {
      std::shared_ptr<Client> victim = co_await a.r.extra_client();
      if (!victim) {
        break;
      }
      a.keep(victim);
      mds = victim.get();
    }
    Journal::Pos pos;
    if (!writers.empty()) {
      pos = co_await j.find_end(*mds, 0);
      co_await j.replay(*mds, pos.expire, pos.end);
      ROp r;
      r.omap_get_header(nullptr, nullptr);
      r.omap_get_vals2("", 1024, nullptr, nullptr, nullptr);
      co_await a.r.read(*mds, j.dirfrag, "omap-header-vals", std::move(r),
                        SendOptions{.flags = MDS});
    }
    auto& w = *writers.emplace_back(std::make_unique<JournalWriter>(j, *mds, !followed, pos));
    if (!replaced.empty()) {
      co_await w.run(a.rand(5, 20));
      replaced.back() = true;
    }
    if (lives > 1) {
      // It has not noticed that the monitors take it for dead, and still writes after the next one
      // has begun
      old.start(w.run(a.rand(20, 100), &replaced.emplace_back(false)));
      co_await a.r.sleep(std::chrono::milliseconds(a.rand(10, 500)));
      co_await a.r.blocklist(*mds);
    } else {
      co_await w.run(a.rand(20, 100));
    }
  }
  if (!replaced.empty()) {
    replaced.back() = true;
  }
  co_await old.wait();
  j.closed = true;
  co_await standby.wait();
  for (auto& w : writers) {
    co_await w->g.wait();
  }
  vector<ObjectRef> all{j.head, j.dirfrag};
  for (auto& [n, o] : j.objects) {
    all.push_back(o);
  }
  co_await retire_all(a, all);
}

/*
 * SimpleRADOSStriper, which libcephsqlite uses: databases that several connections have open. The
 * lock steps of SQLite have guards after the lock call. When one fails nothing may be left of the
 * lock. If the one with the reservation died and its lock timed out, another cleans up after it.
 */
struct Sqlite {
  enum Level { None, Shared, Reserved, Pending, Exclusive };
  static constexpr uint64_t OSIZE = 1 << 22, PAGE = 4096;
  static constexpr const char *LOCK = "striper.lock";
  /// One connection to the database
  struct Db {
    Client& c;
    const string cookie, me;            ///< the address of the client
    Level level = None;
    bool lost = false;                  ///< somebody else took it for dead
    uint64_t epoch = 0, size = 0, allocated = 0, version = 0;
  };
  Actor& a;
  const utime_t duration{a.pick({1, 2, 30}), 0};        ///< cephsqlite_lock_renewal_timeout
  vector<ObjectRef> extents;
  const ObjectRef first;
  Client *victim = nullptr;             ///< its connection stops when it has the reservation
  bool fencing = false;                 ///< somebody has begun to blocklist it
  bool replaced = false;                ///< others have written since, so it may end

  explicit Sqlite(Actor& a) : a(a), extents(names(a)), first(extents[0]) {}
  static vector<ObjectRef> names(Actor& a) {
    vector<ObjectRef> objects;
    for (int i = 0; i < 3; ++i) {
      objects.push_back(a.meta_object(fmt::format("main.db.{:016x}", i)));
    }
    return objects;
  }
  Db open(Client& c) {
    std::ostringstream address;
    address << c.rados.get_addrs();
    return Db{c, a.text(36), address.str()};
  }
  bufferlist num(uint64_t v) const { return a.bl(fmt::format("{:016d}", v)); }
  bufferlist state(Level l) const { return a.bl(fmt::format("{:08d}", int(l))); }
  void lock(WOp& op, const Db& d, Level level, uint8_t flags = LOCK_FLAG_MAY_RENEW) const {
    const auto type = level == Exclusive ? ClsLockType::EXCLUSIVE : ClsLockType::SHARED;
    rados::cls::lock::lock(&op, LOCK, type, d.cookie, "", "striper", duration, flags);
  }
  vector<std::pair<string, bufferlist>> fresh() const;
  Awaitable<> create(Client& c, bool old);
  Awaitable<> upgrade(Client& c);
  Awaitable<bool> get_metadata(Db& d);
  Awaitable<int> try_lock(Db& d, Level next);
  Awaitable<> recover_lock(Db& d);
  Awaitable<bool> acquire(Db& d, Level target);
  Awaitable<> unlock(Db& d, Level to);
  Awaitable<> renew(Db& d);
  Awaitable<> set_metadata(Db& d, uint64_t size);
  Awaitable<> read_pages(Db& d);
  Awaitable<> write_pages(Db& d);
  Awaitable<> transaction(Client& c);
};

/// The xattrs of an empty database
vector<std::pair<string, bufferlist>> Sqlite::fresh() const
{
  return {
    {"striper.version", num(0)},
    {"striper.excl", bufferlist()},
    {"striper.state", state(Shared)},
    {"striper.write_epoch", num(0)},
    {"striper.size", num(0)},
    {"striper.allocated", num(0)},
    {"striper.layout.stripe_unit", num(1)},
    {"striper.layout.stripe_count", num(1)},
    {"striper.layout.object_size", num(OSIZE)},
  };
}

/// old: by a version that did not know all of the xattrs
Awaitable<> Sqlite::create(Client& c, bool old)
{
  WOp op;
  op.create(true);
  for (auto& [name, value] : fresh()) {
    if (!old || name == "striper.version" || a.chance(0.6)) {
      op.setxattr(name.c_str(), value);
    }
  }
  co_await a.r.write(c, first, "create-setxattrs", std::move(op));
}

/// SimpleRADOSStriper::open(): add what is missing, unless another connection was faster
Awaitable<> Sqlite::upgrade(Client& c)
{
  const auto all = fresh();
  for (int rc = -ERANGE; rc == -ERANGE || rc == -EOVERFLOW; ) {
    ROp r;
    for (auto& [name, value] : all) {
      r.getxattr(name.c_str(), nullptr, nullptr);
      r.set_op_flags2(librados::OP_FAILOK);
    }
    auto reply = co_await a.r.read(c, first, "getxattr-multi", std::move(r));
    if (!reply) {
      co_return;
    }
    WOp op;
    bool missing = false;
    for (size_t i = 0; i < all.size(); ++i) {
      if (reply.rvals[i] == -ENODATA) {
        op.setxattr(all[i].first.c_str(), all[i].second);
        missing = true;
      }
    }
    if (!missing) {
      co_return;
    }
    op.assert_version(reply.version);
    auto written = co_await a.r.write(c, first, "setxattrs-then-assert-ver", std::move(op));
    rc = written.rc;
  }
}

Awaitable<bool> Sqlite::get_metadata(Db& d)
{
  ROp r;
  for (const char *x : {"allocated", "excl", "layout.object_size", "layout.stripe_count",
                        "layout.stripe_unit", "size", "state", "version", "write_epoch"}) {
    r.getxattr(("striper." + string(x)).c_str(), nullptr, nullptr);
  }
  auto reply = co_await a.r.read(d.c, first, "getxattr-multi", std::move(r));
  if (!reply) {
    co_return false;
  }
  auto value = [&] (int i) { return std::strtoull(reply.outs[i].to_str().c_str(), nullptr, 10); };
  d.allocated = value(0);
  d.size = value(5);
  d.version = value(7);
  d.epoch = value(8);
  co_return true;
}

Awaitable<int> Sqlite::try_lock(Db& d, Level next)
{
  WOp op;
  lock(op, d, next);
  const char *shape = "cephsqlite-lock-shared";
  // They read: what is given OP what the object has
  switch (next) {
  case Shared:
    op.cmpxattr("striper.state", LIBRADOS_CMPXATTR_OP_GT, state(Pending));
    break;
  case Reserved:
    shape = "cephsqlite-lock-reserve";
    op.cmpxattr("striper.state", LIBRADOS_CMPXATTR_OP_GT, state(Reserved));
    op.setxattr("striper.state", state(Reserved));
    break;
  case Pending:
    shape = "cephsqlite-lock-pending";
    op.cmpxattr("striper.state", LIBRADOS_CMPXATTR_OP_GTE, state(Reserved));
    op.setxattr("striper.state", state(Pending));
    break;
  default:
    shape = "cephsqlite-lock-excl";
    op.cmpxattr("striper.state", LIBRADOS_CMPXATTR_OP_LTE, state(Shared));
    op.cmpxattr("striper.state", LIBRADOS_CMPXATTR_OP_GTE, state(Pending));
    op.cmpxattr("striper.write_epoch", LIBRADOS_CMPXATTR_OP_EQ, num(d.epoch));
    op.setxattr("striper.state", state(Exclusive));
    op.setxattr("striper.write_epoch", num(d.epoch + 1));
    break;
  }
  if (d.level < Reserved && next >= Reserved) {
    op.cmpxattr("striper.excl", LIBRADOS_CMPXATTR_OP_EQ, bufferlist());
    op.setxattr("striper.excl", a.bl(d.me));
  } else if (d.level >= Reserved) {
    op.cmpxattr("striper.excl", LIBRADOS_CMPXATTR_OP_EQ, a.bl(d.me));
  }
  auto reply = co_await a.r.write(d.c, first, shape, std::move(op));
  if (reply) {
    d.level = next;
    d.epoch += next == Exclusive;
  }
  co_return reply.rc;
}

/// The one with the reservation is no longer among the lockers: it died
Awaitable<> Sqlite::recover_lock(Db& d)
{
  ROp r;
  r.getxattr("striper.excl", nullptr, nullptr);
  rados::cls::lock::get_lock_info_start(&r, LOCK);
  auto reply = co_await a.r.read(d.c, first, "cephsqlite-recover-read", std::move(r));
  if (!reply || !reply.outs[0].length()) {
    co_return;
  }
  const string holder = reply.outs[0].to_str();
  std::map<rados::cls::lock::locker_id_t, rados::cls::lock::locker_info_t> lockers;
  ClsLockType type;
  string tag;
  auto p = reply.outs[1].cbegin();
  entity_addrvec_t address;
  if (rados::cls::lock::get_lock_info_finish(&p, &lockers, &type, &tag) < 0 ||
      !address.parse(holder.c_str())) {
    co_return;
  }
  for (auto& [id, l] : lockers) {
    for (auto& x : address.v) {
      if (l.addr.probably_equals(x)) {
        co_return;
      }
    }
  }
  if (victim && holder == open(*victim).me) {
    if (!std::exchange(fencing, true)) {
      co_await a.r.blocklist(*victim);
    }
    while (!victim->fenced_at) {        // each of them sends the command, and waits for the map
      co_await a.r.sleep(5ms);
    }
  }
  WOp op;
  op.cmpxattr("striper.excl", LIBRADOS_CMPXATTR_OP_EQ, a.bl(holder));
  op.setxattr("striper.excl", bufferlist());
  op.setxattr("striper.state", state(Shared));
  lock(op, d, Shared);
  if (co_await a.r.write(d.c, first, "cephsqlite-recover", std::move(op))) {
    d.level = Shared;
  }
}

Awaitable<bool> Sqlite::acquire(Db& d, Level target)
{
  const Level before = d.level;
  Level next = target;
  for (int tries = 0; tries < 30 && !a.r.stopping(); ++tries) {
    const int rc = co_await try_lock(d, next);
    if (rc >= 0) {
      if (d.level == target) {
        co_return co_await get_metadata(d);
      }
      next = target;
      continue;
    }
    if (rc == -EBUSY && next == Exclusive && d.level <= Reserved) {
      next = Pending;
      continue;
    }
    if (rc == -ECANCELED) {
      if (d.level >= Reserved) {
        d.lost = true;
        co_return false;
      }
      co_await recover_lock(d);
      if (d.level == target) {
        co_return co_await get_metadata(d);
      }
    } else if (rc != -EBUSY) {
      break;
    }
    co_await a.r.sleep(5ms);
    if (!co_await get_metadata(d)) {
      break;
    }
    next = target;
  }
  if (d.level > before && before != None) {
    co_await unlock(d, before);
  }
  co_return false;
}

Awaitable<> Sqlite::unlock(Db& d, Level to)
{
  WOp op;
  if (d.level >= Reserved) {
    op.cmpxattr("striper.excl", LIBRADOS_CMPXATTR_OP_EQ, a.bl(d.me));
    if (to < Reserved) {
      op.setxattr("striper.excl", bufferlist());
    }
    op.setxattr("striper.state", state(std::max(to, Shared)));
  }
  if (to >= Shared) {
    lock(op, d, Shared);
  } else {
    rados::cls::lock::unlock(&op, LOCK, d.cookie);
  }
  const char *shape = to >= Shared ? "cephsqlite-downgrade" : "cephsqlite-unlock";
  auto reply = co_await a.r.write(d.c, first, shape, std::move(op));
  d.lost = d.lost || !reply;
  d.level = to;
}

Awaitable<> Sqlite::renew(Db& d)
{
  WOp op;
  lock(op, d, d.level, LOCK_FLAG_MUST_RENEW);
  d.lost = !co_await a.r.write(d.c, first, "lock", std::move(op)) || d.lost;
}

Awaitable<> Sqlite::set_metadata(Db& d, uint64_t size)
{
  WOp op;
  if (size > d.allocated) {
    d.allocated = (1 << 27) + (size + OSIZE - 1) / OSIZE * OSIZE;
    op.setxattr("striper.allocated", num(d.allocated));
  }
  d.size = size;
  op.setxattr("striper.size", num(size));
  op.setxattr("striper.version", num(++d.version));
  co_await a.r.write(d.c, first, "setxattrs", std::move(op));
}

Awaitable<> Sqlite::read_pages(Db& d)
{
  Pipeline p(a.r);
  for (int i = a.rand(0, 4); i > 0; --i) {
    ROp r;
    r.read(a.rand(0, a.pick({15, 1023})) * PAGE, PAGE, nullptr, nullptr);
    p.add(a.r.read(d.c, a.pick(extents), "read-range", std::move(r)));
  }
  co_await p.wait();
}

Awaitable<> Sqlite::write_pages(Db& d)
{
  if (a.chance(0.3)) {
    co_await set_metadata(d, a.rand(1, extents.size() * OSIZE));
  }
  Pipeline p(a.r);
  for (int i = a.rand(1, 12); i > 0; --i) {
    WOp op;
    op.write(a.rand(0, a.pick({15, 1023})) * PAGE, a.data_of(PAGE));
    p.add(a.r.write(d.c, a.pick(extents), "write-range", std::move(op)));
  }
  Group g(a.r);
  auto writer = [&] () -> Awaitable<> {
    while (!replaced) {
      WOp op;
      op.write(a.rand(0, 15) * PAGE, a.data_of(PAGE));
      co_await a.r.write(d.c, a.pick(extents), "write-range", std::move(op));
      co_await a.r.sleep(std::chrono::milliseconds(a.rand(0, 20)));
    }
  };
  if (&d.c == victim) {
    // It does not renew its lock, and still writes when others do: then the OSDs must refuse it
    for (int i = 0; i < 4; ++i) {
      g.start(writer());
    }
  }
  co_await g.wait();
  co_await p.wait();
  replaced = replaced || (victim && &d.c != victim && victim->fenced_at);
  if (d.allocated && a.chance(0.2)) {
    // shrink_alloc: extents that are not there are no error
    for (size_t n = a.rand(1, 2); n < extents.size(); ++n) {
      WOp op;
      op.remove();
      p.add(a.r.write(d.c, extents[n], "delete", std::move(op)));
    }
    co_await p.wait();
    d.allocated = OSIZE;
    WOp op;
    op.setxattr("striper.allocated", num(d.allocated));
    op.setxattr("striper.version", num(++d.version));
    co_await a.r.write(d.c, first, "setxattrs", std::move(op));
  }
}

Awaitable<> Sqlite::transaction(Client& c)
{
  Db d = open(c);
  if (!co_await get_metadata(d) || !co_await acquire(d, Shared)) {
    co_return;
  }
  co_await read_pages(d);
  const bool hot_journal = a.chance(0.1);       // of one that died: no reservation first
  if (a.chance(&c == victim ? 1 : 0.6) && (hot_journal || co_await acquire(d, Reserved))) {
    co_await read_pages(d);
    if (a.chance(0.2) && !d.lost) {
      co_await renew(d);
    }
    if (co_await acquire(d, Exclusive)) {
      co_await write_pages(d);
      if (&c == victim) {
        co_return;
      }
      co_await set_metadata(d, a.rand(1, extents.size() * OSIZE));
    }
  }
  if (d.lost || (duration.sec() < 30 && a.chance(0.1))) {
    co_return;                  // it died with the lock
  }
  if (d.level > Shared && a.chance(0.5)) {
    co_await unlock(d, Shared);
    co_await read_pages(d);
  }
  if (!d.lost) {
    co_await unlock(d, None);
  }
}

Awaitable<> cephfs_sqlite(Actor& a)
{
  Sqlite db(a);
  co_await db.create(a.client(), a.chance(0.3));
  Group opening(a.r);
  for (int i = a.rand(1, 3); i > 0; --i) {
    opening.start(db.upgrade(a.client()));
  }
  co_await opening.wait();
  Group dying(a.r);
  if (db.duration.sec() < 30 && a.chance(0.3)) {
    std::shared_ptr<Client> victim = co_await a.r.extra_client();
    if (victim) {
      a.keep(victim);
      db.victim = victim.get();
      dying.start(db.transaction(*victim));
      // It gets the lock, and the others come shortly before that times out
      co_await a.r.sleep(std::chrono::milliseconds(db.duration.sec() * 1000 - a.rand(0, 500)));
    }
  }
  Step step = [&] (Client& c) { return db.transaction(c); };
  co_await crowd(a, a.rand(2, 6), a.rand(20, 100), step);
  db.replaced = true;
  co_await dying.wait();
  co_await retire_all(a, db.extents);
}

/// cephfs-data-scan: several workers put the largest they have seen on one object
Awaitable<> cephfs_tools(Actor& a)
{
  auto o = a.object("10000000001.00000000");
  Step step = [&] (Client& c) -> Awaitable<> {
    WOp op;
    switch (a.rand(0, 7)) {
    case 0: case 1: case 2: case 3: {
      bufferlist in;
      AccumulateArgs args(a.rand(0, 1000), a.rand(0, 1 << 22), a.rand(1, 1ul << 31),
                          "scan_ceiling", "scan_max_mtime", "scan_max_size");
      args.encode(in);
      op.call("cephfs", "accumulate_inode_metadata", in);
      if (a.chance(0.5)) {
        bufferlist pool;
        encode(a.data.id, pool);
        op.setxattr("scan_pool_id", pool);
      }
      co_await a.r.write(c, o, "cephfs-accumulate", std::move(op));
      break;
    }
    case 4: {
      ROp r;
      for (const char *x : {"scan_ceiling", "scan_max_size", "scan_max_mtime"}) {
        r.getxattr(x, nullptr, nullptr);
      }
      for (const char *x : {"scan_pool_id", "parent", "layout", "symlink"}) {
        r.getxattr(x, nullptr, nullptr);
        r.set_op_flags2(librados::OP_FAILOK);
      }
      co_await a.r.read(c, o, "getxattr-multi", std::move(r));
      break;
    }
    case 5: {
      for (const char *x : {"scan_ceiling", "scan_max_size", "scan_max_mtime", "scan_pool_id"}) {
        op.rmxattr(x);
      }
      op.set_op_flags2(librados::OP_FAILOK);    // only the last
      co_await a.r.write(c, o, "rmxattrs", std::move(op));
      break;
    }
    case 6: {
      ROp r;
      r.getxattrs(nullptr, nullptr);
      co_await a.r.read(c, o, "getxattrs", std::move(r));
      break;
    }
    default: {
      // A client looks for the pool's full flag with a STAT that is a write
      op.assert_exists();
      co_await a.r.write(c, o, "stat-as-write", std::move(op));
      break;
    }
    }
  };
  co_await crowd(a, a.rand(2, 6), a.rand(20, 80), step);
  co_await a.r.retire(o);
}

} // anonymous namespace

void add_cephfs_actors(vector<ActorType>& types)
{
  const unsigned meta = ActorType::omap | ActorType::meta_overwrites;
  types.push_back({"cephfs-file", 16, ActorType::overwrites, cephfs_file});
  types.push_back({"cephfs-copy", 4, ActorType::overwrites, cephfs_copy});
  types.push_back({"cephfs-dir", 10, meta, cephfs_dir});
  types.push_back({"cephfs-tables", 6, meta, cephfs_tables});
  types.push_back({"cephfs-open-files", 3, ActorType::omap, cephfs_open_files});
  types.push_back({"cephfs-journal", 6, meta, cephfs_journal});
  types.push_back({"cephfs-sqlite", 4, ActorType::meta_overwrites, cephfs_sqlite});
  types.push_back({"cephfs-tools", 1, ActorType::overwrites, cephfs_tools});
}

} // namespace client_ops
