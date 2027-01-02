// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:nil -*-
// vim: ts=8 sw=2 sts=2 expandtab

/*
 * ceph_test_rados_client_ops: the data objects of RBD images, as librbd and the kernel client
 * use them: librbd/io/ObjectRequest.cc, CopyupRequest.cc, deep_copy/ObjectCopyRequest.cc,
 * operation/Snapshot*.cc, TrimRequest.cc, FlattenRequest.cc and SparsifyRequest.cc,
 * drivers/block/rbd.c.
 */

#include "cls/lock/cls_lock_client.h"
#include "cls/rbd/cls_rbd_client.h"
#include "common/bit_vector.hpp"
#include "include/interval_set.h"
#include "include/rbd/features.h"
#include "include/rbd/object_map_types.h"
#include "librbd/Types.h"

#include "actors_rbd.h"

namespace client_ops {

using std::map;
using std::string;
using std::vector;
using ceph::decode;
using namespace std::chrono_literals;
namespace cls_client = librbd::cls_client;

namespace {

/// The ways to change an object of an image
enum class Mod { write, writefull, writesame, zero, truncate, truncate0, remove, nothing };

/// A change that is sent again, with the same data, when the object must be copied up first
struct Change {
  Mod m = Mod::nothing;
  uint64_t off = 0, len = 0;            ///< what of the object it replaces
  bufferlist data = {};
};

/// The shapes of a vector, for each Mod
struct Shapes {
  const char *write, *writefull, *writesame, *zero, *truncate, *truncate0, *remove, *nothing;
  const char *of(Mod m) const {
    switch (m) {
    case Mod::write: return write;
    case Mod::writefull: return writefull;
    case Mod::writesame: return writesame;
    case Mod::zero: return zero;
    case Mod::truncate: return truncate;
    case Mod::truncate0: return truncate0;
    case Mod::remove: return remove;
    case Mod::nothing: return nothing;
    }
    ceph_abort();
  }
};
constexpr Shapes PLAIN{"write-hint", "writefull-hint", "writesame", "zero-range", "truncate-tail",
  "create-truncate0", "delete", "write-zero-len"};
constexpr Shapes GUARDED{"guard-write", "guard-writefull", "guard-writesame", "guard-zero",
  "guard-truncate", "guard-truncate", "guard-delete", "guard-write-zero-len"};

/// Object maps are locked by who has the image: the cookie and the tag are empty
void assert_map_locked(WOp& op)
{
  rados::cls::lock::assert_locked(&op, "rbd_lock", ClsLockType::EXCLUSIVE, "", "");
}

struct Image {
  Actor& a;
  const string name;
  const uint64_t size;                  ///< of an object
  vector<ObjectRef> objects;
  Snaps snaps;
  std::shared_ptr<Image> parent;
  uint64_t parent_snap = 0;
  int overlap = 0;                      ///< for so many objects the parent counts
  ObjectRef header, map;                ///< when it has an object map
  std::map<uint64_t, ObjectRef> snap_maps;      ///< each snapshot has an object map too
  vector<ObjectRef> metadata;           ///< all of these, also those that were deleted

  Image(Actor& a, const string& name, int count, uint64_t size)
    : a(a), name(name), size(size), snaps(a, a.data) {
    for (int i = 0; i < count; ++i) {
      objects.push_back(a.object("rbd_data." + name + "." + fmt::format("{:016x}", i)));
    }
  }

  int any_object() { return a.rand(0, objects.size() - 1); }
  bool has_parent(int n) const { return n < overlap; }

  SendOptions options() {
    if (snaps.live.empty() && a.chance(0.7)) {
      // librbd leaves the context out when there is no snapshot, the kernel sends the last seq
      return SendOptions();
    }
    return SendOptions{.snapc = snaps.snapc};
  }
  /// What the kernel client writes with from when a snapshot is made until it has read the header
  SendOptions older_options() {
    SendOptions so;
    if (!snaps.live.empty()) {
      const auto n = a.rand(0, snaps.live.size() - 1);
      so.snapc.snaps.assign(snaps.live.rend() - n, snaps.live.rend());
      so.snapc.seq = n ? snaps.live[n - 1] : 0;
    }
    return so;
  }

  Mod any_mod() {
    return a.pick({Mod::write, Mod::write, Mod::write, Mod::write, Mod::writefull, Mod::writesame,
                   Mod::zero, Mod::truncate, Mod::remove, Mod::remove});
  }
  /// An empty object hides the parent, no object does not
  Change discard_all(int n) const {
    return Change{has_parent(n) ? Mod::truncate0 : Mod::remove, 0, size};
  }
  Change zeroes(int n, uint64_t off, uint64_t len) const {
    if (off + len < size) {
      return Change{Mod::zero, off, len};
    }
    return off ? Change{Mod::truncate, off, size - off} : discard_all(n);
  }
  void range(uint64_t *off, uint64_t *len) {
    const uint64_t unit = a.pick({512ul, 4096ul, 4096ul, 16384ul});
    *off = a.rand(0, size / unit - 1) * unit;
    *len = std::min<uint64_t>(a.pick({1, 1, 2, 8, 64}) * unit, size - *off);
  }
  /// A change of that kind at a random place of object n
  Change change(int n, Mod m) {
    uint64_t off, len;
    range(&off, &len);
    switch (m) {
    case Mod::write:
      if (len < size) {
        return Change{m, off, len, a.data_of(len)};
      }
      [[fallthrough]];
    case Mod::writefull: return Change{Mod::writefull, 0, size, a.data_of(size)};
    case Mod::writesame: return Change{m, off, len, a.data_of(512)};
    case Mod::zero: return zeroes(n, off, len);
    case Mod::truncate: return zeroes(n, std::max(off, 512ul), size);
    case Mod::truncate0: case Mod::remove: return discard_all(n);
    case Mod::nothing: break;
    }
    return Change();
  }
  Change any_change(int n) {
    // An empty write only asks for a copyup: when the image is flattened or encrypted
    return has_parent(n) && a.chance(0.06) ? Change() : change(n, any_mod());
  }

  /// Whether to ask first that the object is there. What replaces all of it can do without the
  /// parent, unless there are snapshots.
  bool guarded(int n, const Change& ch) const {
    return has_parent(n) && (ch.len < size || !snaps.live.empty());
  }

  void hint(WOp& op) {
    op.set_alloc_hint2(size, size, a.pick({0, 0, 0, int(librados::ALLOC_HINT_FLAG_COMPRESSIBLE),
                                           int(librados::ALLOC_HINT_FLAG_INCOMPRESSIBLE)}));
  }
  /// create: the object may not be there, so TRUNCATE 0 has to make it
  void add(WOp& op, const Change& ch, bool hints, bool create) {
    if (hints && (ch.m == Mod::write || ch.m == Mod::writefull || ch.m == Mod::writesame ||
                  ch.m == Mod::nothing)) {
      hint(op);
    }
    switch (ch.m) {
    case Mod::write:
      op.write(ch.off, ch.data);
      if (a.chance(0.2)) {
        op.set_op_flags2(a.pick({LIBRADOS_OP_FLAG_FADVISE_SEQUENTIAL,
                                 LIBRADOS_OP_FLAG_FADVISE_DONTNEED,
                                 LIBRADOS_OP_FLAG_FADVISE_NOCACHE, LIBRADOS_OP_FLAG_FADVISE_FUA}));
      }
      break;
    case Mod::writefull:
      op.write_full(ch.data);
      break;
    case Mod::writesame:
      op.writesame(ch.off, ch.len, ch.data);
      break;
    case Mod::zero:
      op.zero(ch.off, ch.len);
      break;
    case Mod::truncate:
      op.truncate(ch.off);
      break;
    case Mod::truncate0:
      if (create) {
        op.create(false);
      }
      op.truncate(0);
      break;
    case Mod::remove:
      op.remove();
      break;
    case Mod::nothing:
      op.write(0, bufferlist());
      break;
    }
  }

  /*
   * The object map is written before data that makes an object, and before and after data that
   * removes it. This is done with the exclusive lock, which another client may take over at any
   * time.
   */
  Awaitable<bool> update_map(Client& c, int from, int to, uint8_t state,
                             std::optional<uint8_t> current) {
    if (!map) {
      co_return true;
    }
    WOp op;
    assert_map_locked(op);
    cls_client::object_map_update(&op, from, to, state,
                                  current ? boost::optional<uint8_t>(*current) : boost::none);
    auto reply = co_await a.r.write(c, map, "objmap-update", std::move(op));
    co_return bool(reply);
  }
  Awaitable<> before(Client& c, int n, Mod m) {
    if (a.chance(0.5)) {
      co_return;                // the map in memory says so already
    }
    co_await update_map(c, n, n + 1, m == Mod::remove ? OBJECT_PENDING : OBJECT_EXISTS,
                        std::nullopt);
  }
  Awaitable<> after(Client& c, int n, Mod m) {
    if (m == Mod::remove) {
      co_await update_map(c, n, n + 1, OBJECT_NONEXISTENT, OBJECT_PENDING);
    }
  }
};

/// Data and extents of a reply to a SPARSE_READ
bool decode_sparse(const Reply& reply, size_t op, map<uint64_t, uint64_t> *extents,
                   bufferlist *data)
{
  if (!reply || op >= reply.outs.size() || !reply.outs[op].length()) {
    return false;
  }
  auto p = reply.outs[op].cbegin();
  decode(*extents, p);
  decode(*data, p);
  return true;
}

/// The data of a sparse read, with zeroes in between. A wrong reply may get here before it has been
/// checked: extents that do not fit are taken out.
bufferlist spread(map<uint64_t, uint64_t>& extents, const bufferlist& data, uint64_t max)
{
  bufferlist all;
  uint64_t done = 0;
  for (auto i = extents.begin(); i != extents.end(); ++i) {
    const auto [off, len] = *i;
    if (off < all.length() || off > max || len > max - off || len > data.length() - done) {
      extents.erase(i, extents.end());
      break;
    }
    if (len) {
      bufferlist part;
      part.substr_of(data, done, len);
      done += len;
      all.append_zero(off - all.length());
      all.claim_append(part);
    }
  }
  return all;
}

/// What the parent has of an object
struct ParentData {
  bool sparse = false;
  interval_set<uint64_t> extents;       ///< empty also when all of it is zero
  bufferlist all;                       ///< the whole object, with zeroes in between
};

Awaitable<ParentData> read_parent(Image& x, Client& c, int n)
{
  Actor& a = x.a;
  ParentData d;
  d.sparse = a.chance(0.7);
  ROp read;
  if (d.sparse) {
    read.sparse_read(0, x.size, nullptr, nullptr, nullptr);
  } else {
    read.read(0, x.size, nullptr, nullptr);
  }
  auto reply = co_await a.r.read(c, x.parent->objects[n], "read-snap", std::move(read),
                                 SendOptions{.snap = x.parent_snap});
  map<uint64_t, uint64_t> extents;
  bufferlist data;
  if (d.sparse) {
    decode_sparse(reply, 0, &extents, &data);
  } else if (reply && reply.outs[0].length()) {
    data = reply.outs[0];
    extents[0] = data.length();
  }
  d.all = spread(extents, data, x.size);
  if (!data.is_zero()) {
    for (auto [off, len] : extents) {
      if (len) {
        d.extents.union_insert(off, len);
      }
    }
  }
  d.all.append_zero(x.size - d.all.length());
  co_return d;
}

void add_copyup(WOp& op, const ParentData& from)
{
  bufferlist data;
  if (from.sparse) {
    map<uint64_t, uint64_t> extents;
    for (auto [off, len] : from.extents) {
      bufferlist part;
      part.substr_of(from.all, off, len);
      data.claim_append(part);
      extents[off] = len;
    }
    cls_client::sparse_copyup(&op, extents, data);
  } else {
    if (!from.extents.empty()) {
      data.substr_of(from.all, 0, from.extents.range_end());
    }
    cls_client::copyup(&op, data);
  }
}

/*
 * Make an object of a clone from what the parent has, together with the change that waits for it.
 * The snapshots of the clone must see what the parent has too: if that is anything, it is written
 * as if before all of them, and the change right behind it.
 */
Awaitable<> copyup(Image& x, Client& c, int n, std::optional<Change> waiting, bool on_read = false)
{
  Actor& a = x.a;
  auto o = x.objects[n];
  auto from = co_await read_parent(x, c, n);
  const bool zero = from.extents.empty();
  if (zero && waiting && waiting->m == Mod::nothing) {
    co_return;
  }
  const bool in_snaps = !zero && !x.snaps.live.empty();
  if (x.map && (in_snaps || on_read)) {
    Pipeline maps(a.r);
    if (in_snaps) {
      // no lock protects the maps of the snapshots
      uint8_t state = OBJECT_EXISTS;
      for (auto& [id, map] : x.snap_maps) {
        WOp op;
        cls_client::object_map_update(&op, n, n + 1, state, boost::none);
        maps.add(a.r.write(c, map, "objmap-update-snap", std::move(op)));
        state = OBJECT_EXISTS_CLEAN;
      }
    }
    if (on_read) {
      WOp op;
      assert_map_locked(op);
      cls_client::object_map_update(&op, n, n + 1, in_snaps ? OBJECT_EXISTS_CLEAN : OBJECT_EXISTS,
                                    boost::none);
      maps.add(a.r.write(c, x.map, "objmap-update", std::move(op)));
    }
    co_await maps.wait();
  }
  const bool apart = on_read || (!zero && !x.snaps.live.empty());
  const bool kernel = waiting && !from.sparse && a.chance(0.5);
  vector<Change> changes;
  if (waiting) {
    const bool trim = waiting->m == Mod::remove;
    changes.push_back(std::move(*waiting));
    while (!kernel && !trim && a.chance(0.3)) {
      // others that waited for the same copyup: they may write to the same place
      changes.push_back(x.change(n, a.pick({Mod::write, Mod::write, Mod::writesame, Mod::zero,
                                            Mod::writefull, Mod::truncate})));
    }
  }
  if (!apart && !kernel) {
    // nobody will see what the changes replace
    interval_set<uint64_t> replaced, both;
    for (auto& ch : changes) {
      if (ch.len) {
        replaced.union_insert(ch.off, ch.len);
      }
    }
    both.intersection_of(from.extents, replaced);
    from.extents.subtract(both);
  }

  Pipeline p(a.r);
  WOp op;
  add_copyup(op, from);
  if (!kernel) {
    x.hint(op);
  }
  if (apart) {
    p.add(a.r.write(c, o, "copyup-empty-snapc", std::move(op)));
    op = WOp();
  }
  for (auto& ch : changes) {
    x.add(op, ch, kernel, false);
  }
  if (op.size()) {
    const char *shape = changes.empty() ? "copyup-only" : changes.size() > 1 ? "copyup-overlap"
      : apart ? "copyup-mods" : "copyup-write";
    p.add(a.r.write(c, o, shape, std::move(op), x.options()));
  }
  co_await p.wait();
}

/// Send one change, and what follows when an object of a clone is not there
Awaitable<> send(Image& x, Client& c, int n, Change ch, const char *shape = nullptr)
{
  Actor& a = x.a;
  const bool guard = x.guarded(n, ch);
  const bool hints = ch.m == Mod::nothing || a.chance(0.8);
  WOp op;
  if (guard) {
    op.assert_exists();
  }
  x.add(op, ch, hints, !guard);
  if (!shape) {
    shape = (guard ? GUARDED : PLAIN).of(ch.m);
    if (ch.m == Mod::write && !guard) {
      auto& ops = op.raw().ops;
      shape = ops.back().op.flags ? "write-fadvise" : !hints ? "write-range"
        : ops[0].op.alloc_hint.flags ? "write-comp-hint" : shape;
    }
  }
  const bool behind = !guard && a.chance(0.05);
  auto reply = co_await a.r.write(c, x.objects[n], shape, std::move(op),
                                  behind ? x.older_options() : x.options());
  if (guard && reply.rc == -ENOENT) {
    co_await copyup(x, c, n, std::move(ch));
  }
}

/// A write request of an image
Awaitable<> change(Image& x, Client& c, int n, Change ch, const char *shape = nullptr)
{
  const Mod m = ch.m;
  co_await x.before(c, n, m);
  co_await send(x, c, n, std::move(ch), shape);
  co_await x.after(c, n, m);
}

Awaitable<> change_any(Image& x, Client& c)
{
  const int n = x.any_object();
  co_await change(x, c, n, x.any_change(n));
}

/// Discard whole objects, many at once
Awaitable<> discard(Image& x, Client& c)
{
  Actor& a = x.a;
  const int from = x.any_object();
  const int to = std::min<int>(x.objects.size(), from + a.rand(1, 4));
  Group g(a.r);
  for (int n = from; n < to; ++n) {
    g.start(change(x, c, n, x.discard_all(n)));
  }
  co_await g.wait();
}

/// Written as data
Change data_zeroes(const Image& x, uint64_t off, uint64_t len)
{
  Change ch{len < x.size ? Mod::write : Mod::writefull, off, len};
  ch.data.append_zero(len);
  return ch;
}

/// Zeroes to the byte
Awaitable<> write_zeroes(Image& x, Client& c)
{
  Actor& a = x.a;
  const int n = x.any_object();
  const uint64_t off = a.rand(1, x.size - 1);
  const uint64_t len = a.chance(0.3) ? x.size - off : std::min(x.size - off, a.rand(1, 20000));
  const uint64_t from = p2roundup<uint64_t>(off, 512), to = p2align<uint64_t>(off + len, 512);
  if (from >= to || a.chance(0.6)) {
    co_await change(x, c, n, x.zeroes(n, off, len), "discard-any-byte");
    co_return;
  }
  // As data: what is no whole sector goes by itself, at the same time
  Group g(a.r);
  if (off < from) {
    g.start(change(x, c, n, data_zeroes(x, off, from - off)));
  }
  Change same{Mod::writesame, from, to - from};
  same.data.append_zero(512);
  g.start(change(x, c, n, std::move(same)));
  if (to < off + len) {
    g.start(change(x, c, n, data_zeroes(x, to, off + len - to)));
  }
  co_await g.wait();
}

/*
 * COMPARE AND WRITE. What is not there compares as zeroes, or as what the parent has, but for that
 * the object has to be copied up: the compare would not see what the same request writes.
 */
Awaitable<> compare_and_write(Image& x, Client& c)
{
  Actor& a = x.a;
  const int n = x.any_object();
  auto o = x.objects[n];
  const auto ch = x.change(n, a.chance(0.15) ? Mod::writefull : Mod::write);
  ROp read;
  read.read(ch.off, ch.len, nullptr, nullptr);
  auto reply = co_await a.r.read(c, o, "read-range", std::move(read));
  bufferlist expect;
  if (a.chance(0.15)) {
    expect = a.data_of(ch.len);
  } else if (reply) {
    expect.substr_of(reply.outs[0], 0, std::min<uint64_t>(ch.len, reply.outs[0].length()));
  } else if (x.has_parent(n)) {
    auto from = co_await read_parent(x, c, n);
    expect.substr_of(from.all, ch.off, ch.len);
  }
  expect.append_zero(ch.len - expect.length());
  co_await x.before(c, n, ch.m);
  for (int tries = 0; tries < 2; ++tries) {
    const bool guard = x.guarded(n, ch);
    WOp op;
    if (guard) {
      op.assert_exists();
    }
    x.hint(op);
    op.cmpext(ch.off, expect, nullptr);
    x.add(op, ch, false, false);
    const char *shape = ch.m == Mod::writefull ? "cmpext-writefull" : "cmpext-write";
    auto done = co_await a.r.write(c, o, shape, std::move(op), x.options());
    if (!guard || done.rc != -ENOENT) {
      break;
    }
    co_await copyup(x, c, n, std::nullopt);
  }
}

/*
 * librbd/crypto/CryptoObjectDispatch.cc: read the blocks around a write, and write if the object is
 * still the same. For a clone an empty write asks for the copyup. If the parent has only zeroes,
 * there is no copyup, and STAT and CREATE cannot both succeed: the write goes with a copyup of
 * nothing.
 */
Awaitable<> encrypted_write(Image& x, Client& c)
{
  Actor& a = x.a;
  const uint64_t block = 4096;
  const int n = x.any_object();
  auto o = x.objects[n];
  const uint64_t off = a.rand(0, x.size / 512 - 1) * 512;
  const uint64_t len = std::min<uint64_t>(a.rand(1, 20) * 512, x.size - off);
  Change ch{Mod::write, p2align(off, block)};
  ch.len = p2roundup(off + len, block) - ch.off;
  ch.data = a.data_of(ch.len);
  bool may_copyup = true;
  for (int tries = 0; tries < 5 && !a.r.stopping(); ++tries) {
    ROp read;
    read.read(ch.off, block, nullptr, nullptr);
    if (a.chance(0.3)) {
      read.read(off, len, nullptr, nullptr);
    }
    read.read(ch.off + ch.len - block, block, nullptr, nullptr);
    auto reply = co_await a.r.read(c, o, "read-version-triple", std::move(read));
    if (reply.rc == -ENOENT && may_copyup && x.has_parent(n)) {
      may_copyup = false;
      co_await change(x, c, n, Change());
      continue;
    }
    const bool parent = x.has_parent(n);
    const char *shape;
    WOp op;
    if (parent) {
      op.assert_exists();
    }
    if (reply.rc == -ENOENT) {
      op.create(true);
      shape = parent ? "guard-crypto-create" : "create-write";
    } else if (reply && reply.version) {
      op.assert_version(reply.version);
      shape = parent ? "assert-ver-write-clone" : "assert-ver-write";
    } else {
      co_return;
    }
    x.add(op, ch, true, false);
    auto done = co_await a.r.write(c, o, shape, std::move(op), x.options());
    if (parent && done.rc == -ENOENT) {
      co_await copyup(x, c, n, std::move(ch));
      co_return;
    }
    if (done.rc != -ERANGE && done.rc != -EEXIST) {
      co_return;
    }
  }
}

Awaitable<> read(Image& x, Client& c)
{
  Actor& a = x.a;
  const int n = x.any_object();
  auto o = x.objects[n];
  SendOptions options;
  if (!x.snaps.live.empty() && a.chance(0.3)) {
    options.snap = a.pick(x.snaps.live);
  }
  if (a.chance(0.2)) {
    options.flags = a.pick({int(librados::OPERATION_BALANCE_READS),
                            int(librados::OPERATION_LOCALIZE_READS)});
  }
  struct Extent { uint64_t off, len; bool sparse; };
  vector<Extent> extents(a.pick({1, 1, 1, 2, 3, 8}));
  for (auto& e : extents) {
    x.range(&e.off, &e.len);
    e.sparse = a.chance(0.5);
  }
  auto build = [&] {
    ROp op;
    for (auto& e : extents) {
      if (e.sparse) {
        op.sparse_read(e.off, e.len, nullptr, nullptr, nullptr);
      } else {
        op.read(e.off, e.len, nullptr, nullptr);
      }
      if (a.chance(0.1)) {
        op.set_op_flags2(LIBRADOS_OP_FLAG_FADVISE_SEQUENTIAL | LIBRADOS_OP_FLAG_FADVISE_NOCACHE);
      }
    }
    return op;
  };
  const char *shape = options.flags ? "read-replica" : extents.size() > 1 ? "read-multi"
    : extents[0].sparse ? "sparse-read-range" : "read-range";
  auto reply = co_await a.r.read(c, o, shape, build(), options);
  if (reply.rc != -ENOENT || !x.has_parent(n)) {
    co_return;
  }
  co_await a.r.read(c, x.parent->objects[n], "read-snap", build(),
                    SendOptions{.snap = x.parent_snap});
  if (options.snap == CEPH_NOSNAP && a.chance(0.3)) {
    co_await copyup(x, c, n, std::nullopt, true);
  }
}

/*
 * The exclusive lock of the object map goes from client to client. The one that has it gives it up
 * when asked to, or it is broken. An update of the object map by the wrong one must fail.
 */
Awaitable<> take_lock(Image& x, Client& c)
{
  Actor& a = x.a;
  if (!x.map) {
    co_return;
  }
  auto lock = [&] () -> Awaitable<Reply> {
    WOp op;
    rados::cls::lock::lock(&op, "rbd_lock", ClsLockType::EXCLUSIVE, "", "", "", utime_t(), 0);
    co_return co_await a.r.write(c, x.map, "lock", std::move(op));
  };
  auto reply = co_await lock();
  if (reply.rc == -EBUSY) {
    ROp info;
    rados::cls::lock::get_lock_info_start(&info, "rbd_lock");
    auto got = co_await a.r.read(c, x.map, "cls-xattr-read", std::move(info));
    if (!got) {
      co_return;
    }
    map<rados::cls::lock::locker_id_t, rados::cls::lock::locker_info_t> lockers;
    ClsLockType type;
    string tag;
    auto p = got.outs[0].cbegin();
    if (rados::cls::lock::get_lock_info_finish(&p, &lockers, &type, &tag) < 0) {
      co_return;
    }
    for (auto& [id, info] : lockers) {
      WOp op;
      rados::cls::lock::break_lock(&op, "rbd_lock", id.cookie, id.locker);
      co_await a.r.write(c, x.map, "lock", std::move(op));
    }
    reply = co_await lock();
  }
  if (reply) {
    ROp load;
    cls_client::object_map_load_start(&load);
    co_await a.r.read(c, x.map, "cls-sync-read", std::move(load));
  }
}

Awaitable<> create_snap(Image& x, Client& c)
{
  Actor& a = x.a;
  const auto id = co_await x.snaps.create();
  if (!id) {
    co_return;
  }
  if (x.header) {
    WOp op;
    cls_client::snapshot_add(&op, *id, "snap" + std::to_string(*id),
                             cls::rbd::UserSnapshotNamespace());
    co_await a.r.write(c, x.header, "rbd-snapshot-write", std::move(op));
  }
  if (!x.map) {
    co_return;
  }
  ROp load;
  load.read(0, 0, nullptr, nullptr);
  auto bits = co_await a.r.read(c, x.map, "read-whole", std::move(load));
  if (!bits) {
    co_return;
  }
  auto copy = a.meta_object("rbd_object_map." + x.name + "." + fmt::format("{:016x}", *id));
  x.metadata.push_back(copy);
  WOp save;
  save.write_full(bits.outs[0]);
  co_await a.r.write(c, copy, "writefull", std::move(save));
  if (std::ranges::count(x.snaps.live, *id)) {
    x.snap_maps[*id] = copy;
  }
  WOp op;
  assert_map_locked(op);
  cls_client::object_map_snap_add(&op);
  co_await a.r.write(c, x.map, "objmap-snap", std::move(op));
}

Awaitable<> roll_back(Image& x, Client& c)
{
  Actor& a = x.a;
  const uint64_t snap = a.pick(x.snaps.live);
  if (auto m = x.snap_maps.find(snap); m != x.snap_maps.end()) {
    ROp load;
    load.read(0, 0, nullptr, nullptr);
    auto bits = co_await a.r.read(c, m->second, "read-whole", std::move(load));
    if (bits) {
      WOp op;
      assert_map_locked(op);
      op.write_full(bits.outs[0]);
      co_await a.r.write(c, x.map, "objmap-rollback", std::move(op));
    }
  }
  // All objects go back, also those that the snapshot does not have
  Pipeline p(a.r);
  for (auto& o : x.objects) {
    WOp op;
    op.selfmanaged_snap_rollback(snap);
    p.add(a.r.write(c, o, "rollback", std::move(op), x.options()));
  }
  co_await p.wait();
}

Awaitable<> remove_snap(Image& x, Client& c)
{
  Actor& a = x.a;
  const uint64_t id = a.pick(x.snaps.live);
  if (x.header) {
    WOp op;
    cls_client::snapshot_trash_add(&op, id);
    co_await a.r.write(c, x.header, "rbd-snapshot-write", std::move(op));
    ROp get;
    cls_client::snapshot_get_start(&get, id);
    co_await a.r.read(c, x.header, "cls-omap-point-read", std::move(get));
  }
  if (auto m = x.snap_maps.find(id); m != x.snap_maps.end()) {
    auto map = m->second;
    x.snap_maps.erase(m);
    ROp load;
    cls_client::object_map_load_start(&load);
    auto reply = co_await a.r.read(c, map, "cls-sync-read", std::move(load));
    ceph::BitVector<2> bits;
    if (reply && reply.outs[0].length()) {
      auto p = reply.outs[0].cbegin();
      if (cls_client::object_map_load_finish(&p, &bits) == 0) {
        // what was written before this snapshot is new to the next one, or to the image
        auto next = x.snap_maps.upper_bound(id);
        const bool head = next == x.snap_maps.end();
        WOp op;
        if (head) {
          assert_map_locked(op);
        }
        cls_client::object_map_snap_remove(&op, bits);
        co_await a.r.write(c, head ? x.map : next->second, "objmap-snap", std::move(op));
      }
    }
    WOp op;
    op.remove();
    co_await a.r.write(c, map, "delete", std::move(op));
  }
  const bool removed = co_await x.snaps.remove_id(id, x.objects);
  if (removed && x.header) {
    WOp op;
    cls_client::snapshot_remove(&op, id);
    co_await a.r.write(c, x.header, "rbd-snapshot-write", std::move(op));
  }
}

Awaitable<> snapshots(Image& x, Client& c)
{
  Actor& a = x.a;
  if (a.chance(0.5)) {
    co_await take_lock(x, c);
  }
  const size_t live = x.snaps.live.size();
  if (!live || (live < 4 && a.chance(0.5))) {
    co_await create_snap(x, c);
  } else if (a.chance(0.5)) {
    co_await roll_back(x, c);
  } else {
    co_await remove_snap(x, c);
  }
}

/// Smaller, and then as large as before: ResizeRequest.cc and TrimRequest.cc
Awaitable<> resize(Image& x, Client& c)
{
  Actor& a = x.a;
  const int count = x.objects.size();
  const int keep = a.rand(x.overlap ? count / 2 : 0, count - 1);
  co_await take_lock(x, c);
  co_await x.update_map(c, keep, count, OBJECT_PENDING, OBJECT_EXISTS);
  {
    Group g(a.r);
    for (int n = keep; n < count; ++n) {
      // Not as when it is discarded: the parent will not show, as it does not count any more. If
      // there are snapshots they must get what it has, by a copyup with the DELETE right behind it.
      g.start(send(x, c, n, Change{Mod::remove, 0, x.size}));
    }
    co_await g.wait();
  }
  co_await x.update_map(c, keep, count, OBJECT_NONEXISTENT, OBJECT_PENDING);
  if (keep && a.chance(0.6)) {
    co_await change(x, c, keep - 1, x.change(keep - 1, Mod::truncate));
  }
  x.overlap = std::min(x.overlap, keep);
  for (int n : {keep, count}) {
    if (x.map) {
      WOp op;
      assert_map_locked(op);
      const bool repair = a.chance(0.1);
      if (repair) {
        op.truncate(0);
      }
      cls_client::object_map_resize(&op, n, OBJECT_NONEXISTENT);
      const char *shape = repair ? "objmap-repair" : n < count ? "objmap-shrink" : "objmap-resize";
      co_await a.r.write(c, x.map, shape, std::move(op));
    }
    if (x.header) {
      WOp op;
      cls_client::set_size(&op, n * x.size);
      co_await a.r.write(c, x.header, "rbd-header-set", std::move(op));
    }
  }
}

/// What the object map has is made up again from the objects
Awaitable<> rebuild_map(Image& x, Client& c)
{
  Actor& a = x.a;
  if (!x.map) {
    co_return;
  }
  co_await take_lock(x, c);
  ceph::BitVector<2> bits;
  bits.resize(x.objects.size());
  for (size_t n = 0; n < x.objects.size(); ++n) {
    ROp list;
    list.list_snaps(nullptr, nullptr);
    auto reply = co_await a.r.read(c, x.objects[n], "list-snaps", std::move(list),
                                   SendOptions{.snap = CEPH_SNAPDIR});
    bits[n] = reply ? OBJECT_EXISTS : OBJECT_NONEXISTENT;
  }
  WOp op;
  assert_map_locked(op);
  cls_client::object_map_save(&op, bits);
  co_await a.r.write(c, x.map, "objmap-save", std::move(op));
}

/*
 * Give back what is zero. Where class methods cannot read data, librbd reads it, and deletes or
 * cuts the object if it is still zero from there to the end of the object, which may be longer than
 * what there is.
 */
Awaitable<> sparsify(Image& x, Client& c)
{
  Actor& a = x.a;
  const int n = x.any_object();
  auto o = x.objects[n];
  const uint64_t unit = a.pick({4096ul, 65536ul});
  if (a.chance(0.6)) {
    // What a guest does before: fill it with zeroes, from some point on
    const uint64_t from = a.pick({0ul, 0ul, a.rand(0, x.size / 4096 - 1) * 4096});
    co_await change(x, c, n, data_zeroes(x, from, x.size - from - a.rand(0, 1) * 512));
  }
  if (a.data.class_reads() || a.chance(0.02)) {
    const bool may_remove = !x.has_parent(n);
    WOp op;
    cls_client::sparsify(&op, unit, may_remove);
    auto reply = co_await a.r.write(c, o, "sparsify", std::move(op), x.options());
    if (reply && may_remove && x.map) {
      const bool locked = co_await x.update_map(c, n, n + 1, OBJECT_PENDING, OBJECT_EXISTS);
      if (locked) {
        // the method does not say whether the object is still there
        ROp stat;
        stat.stat2(nullptr, nullptr, nullptr);
        auto found = co_await a.r.read(c, o, "stat-plain", std::move(stat));
        co_await x.update_map(c, n, n + 1, found ? OBJECT_EXISTS : OBJECT_NONEXISTENT,
                              OBJECT_PENDING);
      }
    }
    if (reply.rc != -EOPNOTSUPP) {
      co_return;
    }
  }
  for (int tries = 0; tries < 3; ++tries) {
    ROp read;
    read.sparse_read(0, x.size, nullptr, nullptr, nullptr);
    auto reply = co_await a.r.read(c, o, "sparse-read-range", std::move(read));
    map<uint64_t, uint64_t> extents;
    bufferlist data, zeroes;
    if (!decode_sparse(reply, 0, &extents, &data)) {
      co_return;
    }
    data = spread(extents, data, x.size);
    uint64_t used = data.length();
    const char *p = data.c_str();
    while (used && !p[used - 1]) {
      --used;
    }
    const uint64_t end = p2roundup(used, unit);
    if (data.length() && end >= data.length()) {
      co_return;                // no zeroes at the end
    }
    const bool all = end == 0 && !x.has_parent(n);
    if (all) {
      const bool locked = co_await x.update_map(c, n, n + 1, OBJECT_PENDING, OBJECT_EXISTS);
      if (!locked) {
        co_return;
      }
    }
    zeroes.append_zero(x.size - end);
    WOp op;
    op.cmpext(end, zeroes, nullptr);
    if (all) {
      op.remove();
    } else {
      op.truncate(end);
    }
    auto done = co_await a.r.write(c, o, all ? "cmpext-delete" : "cmpext-truncate", std::move(op),
                                   x.options());
    if (done.rc <= -MAX_ERRNO) {
      continue;                 // not zero any more
    }
    if (all) {
      co_await x.update_map(c, n, n + 1, OBJECT_NONEXISTENT, OBJECT_PENDING);
    }
    co_return;
  }
}

/*
 * FlattenRequest.cc: an empty write to each object, up to ten at a time while the image is in use.
 * It asks for a copyup where there is no object yet. Then the parent goes.
 */
Awaitable<> flatten(Image& x)
{
  Actor& a = x.a;
  Client& c = a.client();
  int next = 0;
  auto some = [&] () -> Awaitable<> {
    while (next < x.overlap && !a.r.stopping()) {
      const int n = next++;
      co_await send(x, c, n, Change());
    }
  };
  co_await a.r.sleep(std::chrono::milliseconds(a.rand(0, 3000)));
  Group g(a.r);
  for (int i = 0; i < 10; ++i) {
    g.start(some());
  }
  co_await g.wait();
  x.overlap = 0;
  if (x.header) {
    WOp op;
    cls_client::parent_detach(&op);
    co_await a.r.write(c, x.header, "rbd-parent-child", std::move(op));
  }
}

Awaitable<> image_step(Image& x, Client& c)
{
  switch (x.a.rand(0, 34)) {
  case 0: case 1: return discard(x, c);
  case 2: case 3: return compare_and_write(x, c);
  case 4: case 5: return encrypted_write(x, c);
  case 6: case 7: return snapshots(x, c);
  case 8: return take_lock(x, c);
  case 9: return x.a.chance(0.6) ? resize(x, c) : rebuild_map(x, c);
  case 10: return sparsify(x, c);
  case 11: case 12: return write_zeroes(x, c);
  case 13: case 14: case 15: case 16: case 17: case 18: case 19: case 20: return read(x, c);
  default: return change_any(x, c);
  }
}

Awaitable<> make_header(Image& x)
{
  Actor& a = x.a;
  if (a.meta.supports_omap && a.meta.class_reads()) {
    x.header = a.meta_object("rbd_header." + x.name);
    x.metadata.push_back(x.header);
    WOp op;
    op.create(true);
    cls_client::create_image(&op, x.objects.size() * x.size, 22, RBD_FEATURES_DEFAULT,
                             "rbd_data." + x.name, -1);
    co_await a.r.write(a.client(), x.header, "create-rbd-header", std::move(op));
    if (x.parent) {
      WOp attach;
      cls::rbd::ParentImageSpec spec(a.data.id, "", x.parent->name, x.parent_snap);
      cls_client::parent_attach(&attach, spec, x.overlap * x.size, false);
      co_await a.r.write(a.client(), x.header, "rbd-parent-child", std::move(attach));
    }
  }
  if (a.meta.overwrites && a.meta.class_reads()) {
    x.map = a.meta_object("rbd_object_map." + x.name);
    x.metadata.push_back(x.map);
    WOp op;
    cls_client::object_map_resize(&op, x.objects.size(), OBJECT_NONEXISTENT);
    co_await a.r.write(a.client(), x.map, "objmap-resize", std::move(op));
    co_await take_lock(x, a.client());
  }
}

Awaitable<> retire_image(Image& x)
{
  co_await x.snaps.remove_all(x.objects);
  co_await retire_all(x.a, x.objects, x.snaps.snapc);
  co_await retire_all(x.a, x.metadata);
}

Awaitable<> fill(Image& x, Client& c, int percent)
{
  Actor& a = x.a;
  Pipeline p(a.r);
  for (size_t n = 0; n < x.objects.size(); ++n) {
    if (int(a.rand(1, 100)) <= percent) {
      const auto ch = x.change(n, a.pick({Mod::write, Mod::writefull}));
      WOp op;
      x.add(op, ch, true, false);
      p.add(a.r.write(c, x.objects[n], PLAIN.of(ch.m), std::move(op), x.options()));
    }
  }
  co_await p.wait();
}

Awaitable<> rbd_image(Actor& a)
{
  Image x(a, a.text(6), a.rand(1, 6), a.pick({65536ul, 262144ul, 1048576ul}));
  co_await make_header(x);
  Step step = [&x] (Client& c) { return image_step(x, c); };
  co_await crowd(a, a.rand(1, 6), a.rand(40, 200), step);
  co_await retire_image(x);
}

Awaitable<> rbd_clone(Actor& a)
{
  const string name = a.text(6);
  const int count = a.rand(1, 6);
  const uint64_t size = a.pick({65536ul, 262144ul});
  auto parent = std::make_shared<Image>(a, name + "p", count, size);
  Image x(a, name + "c", count, size);
  co_await fill(*parent, a.client(), 80);
  const auto snap = co_await parent->snaps.create();
  if (snap) {
    x.parent = parent;
    x.parent_snap = *snap;
    x.overlap = a.chance(0.8) ? count : a.rand(1, count);
    co_await fill(*parent, a.client(), 50);     // the parent goes on
  }
  co_await make_header(x);
  {
    Group g(a.r);
    Step step = [&x] (Client& c) { return image_step(x, c); };
    g.start(crowd(a, a.rand(1, 6), a.rand(40, 200), step));
    if (a.chance(0.5)) {
      g.start(flatten(x));
    }
    co_await g.wait();
  }
  co_await retire_image(x);
  co_await retire_image(*parent);
}

/*
 * A guest with a deep queue, on one or two objects: writes that overlap, neighbours in one stripe,
 * and a range that is written again before the reply to the first write. The writes of one client
 * take effect in the order that it sent them.
 */
Awaitable<> rbd_queue_depth(Actor& a)
{
  Image x(a, a.text(6), a.rand(1, 2), a.pick({65536ul, 262144ul, 1048576ul, 4194304ul}));
  // Around the borders of chunks and stripes
  const uint64_t stripe = std::max<uint64_t>(a.data.stripe_width, 8192);
  vector<uint64_t> places;
  for (int i = a.rand(1, 4); i > 0; --i) {
    const uint64_t border = a.rand(0, x.size / stripe) * stripe + a.pick({0ul, 4096ul, stripe / 2});
    const uint64_t before = std::min<uint64_t>(border, a.rand(0, 8) * 512);
    places.push_back(std::min(border - before, x.size - 512));
  }
  auto request = [&] (Client& c) -> Awaitable<> {
    const int n = x.any_object();
    auto o = x.objects[n];
    const uint64_t off = std::min(a.pick(places) + a.rand(0, 8) * 512, x.size - 512);
    const uint64_t len = std::min(a.rand(1, a.pick({2, 16, 64})) * 512, x.size - off);
    switch (a.rand(0, 49)) {
    case 0: co_await send(x, c, n, x.change(n, Mod::writefull)); break;
    case 1: co_await send(x, c, n, x.discard_all(n)); break;
    case 2: co_await send(x, c, n, x.zeroes(n, off, x.size)); break;
    case 3: case 4: case 5: co_await send(x, c, n, x.zeroes(n, off, len)); break;
    case 6: case 7: case 8:
      co_await send(x, c, n, Change{Mod::writesame, off, len, a.data_of(512)});
      break;
    case 9: case 10: case 11: {
      // A compare with what the request right before it writes
      const Change first{Mod::write, off, len, a.data_of(len)};
      const Change second{Mod::write, off, len, a.data_of(len)};
      Pipeline p(a.r);
      WOp op, compare;
      x.add(op, first, true, false);
      p.add(a.r.write(c, o, "write-hint", std::move(op), x.options()));
      x.hint(compare);
      compare.cmpext(off, first.data, nullptr);
      x.add(compare, second, false, false);
      p.add(a.r.write(c, o, "cmpext-write", std::move(compare), x.options()));
      co_await p.wait();
      break;
    }
    case 12:
      if (x.snaps.live.size() < 3) {
        co_await x.snaps.create();
      } else {
        co_await x.snaps.remove_id(a.pick(x.snaps.live), x.objects);
      }
      break;
    case 13: case 14: case 15: case 16: case 17: case 18: case 19: case 20: case 21: case 22: {
      ROp op;
      const bool sparse = a.chance(0.3);
      if (sparse) {
        op.sparse_read(off, len, nullptr, nullptr, nullptr);
      } else {
        op.read(off, len, nullptr, nullptr);
      }
      SendOptions options;
      if (!x.snaps.live.empty() && a.chance(0.2)) {
        options.snap = a.pick(x.snaps.live);
      }
      co_await a.r.read(c, o, sparse ? "sparse-read-range" : "read-range", std::move(op), options);
      break;
    }
    default: co_await send(x, c, n, Change{Mod::write, off, len, a.data_of(len)}); break;
    }
  };
  int requests = 0;
  auto slot = [&] (Client& c) -> Awaitable<> {
    while (requests-- > 0 && !a.r.stopping()) {
      co_await request(c);
    }
  };
  const int depth = a.pick({16, 32, 32, 64}), clients = a.chance(0.7) ? 1 : 2;
  requests = clients * depth * a.rand(3, 12);
  Group g(a.r);
  for (int i = 0; i < clients; ++i) {
    Client& c = a.client();
    for (int n = 0; n < depth; ++n) {
      g.start(slot(c));
    }
  }
  co_await g.wait();
  co_await retire_image(x);
}

/*
 * A copy with all snapshots: each object is written once for each of them, the oldest first, with
 * what the snapshot context was then. A migration does this while clients write to the new image,
 * and the guard on the snapshot context refuses what is there already.
 *
 * hides: the source is a clone, so what is zero in it must not show the parent.
 */
Awaitable<> copy_object(Actor& a, Image& from, Image& to, vector<SnapContext> contexts, int n,
                        bool guard, bool hides)
{
  Client& c = a.client();
  ROp list;
  list.list_snaps(nullptr, nullptr);
  co_await a.r.read(c, from.objects[n], "list-snaps", std::move(list),
                    SendOptions{.snap = CEPH_SNAPDIR});
  // As far as it has been copied: whether there is an object, its data, and its size
  bool there = false;
  interval_set<uint64_t> copied;
  uint64_t end = 0;
  for (size_t i = 0; i < contexts.size() && !a.r.stopping(); ++i) {
    SendOptions at;
    if (i < from.snaps.live.size()) {
      at.snap = from.snaps.live[i];
    }
    ROp read;
    for (uint64_t off = 0; off < from.size; off += from.size / 4) {
      read.sparse_read(off, from.size / 4, nullptr, nullptr, nullptr);
    }
    auto reply = co_await a.r.read(c, from.objects[n], "read-snap", std::move(read), at);
    WOp op;
    if (guard) {
      const uint64_t seq = contexts[i].seq;
      cls_client::assert_snapc_seq(&op, seq, cls::rbd::ASSERT_SNAPC_SEQ_GT_SNAPSET_SEQ);
    }
    const char *shape = guard ? "snapc-seq-guard-deep-copy" : "deep-copy-write";
    if (reply.rc == -ENOENT) {
      if (!std::exchange(there, false)) {
        continue;
      }
      copied.clear();
      end = 0;
      op.remove();
      if (!guard) {
        shape = "delete-old-snapc";
      }
    } else {
      struct Part { uint64_t len; bufferlist data; };           // no data: it is zero now
      map<uint64_t, Part> parts;
      interval_set<uint64_t> written;
      for (int e = 0; e < 4; ++e) {
        map<uint64_t, uint64_t> extents;
        bufferlist data;
        if (!decode_sparse(reply, e, &extents, &data)) {
          continue;
        }
        const auto all = spread(extents, data, from.size);
        for (auto [off, len] : extents) {
          if (!len) {
            continue;
          }
          bufferlist part;
          part.substr_of(all, off, len);
          parts[off] = Part{len, part};
          written.union_insert(off, len);
        }
      }
      auto zeroed = std::exchange(copied, written);
      if (hides && i == 0) {
        zeroed.clear();
        zeroed.insert(0, from.size);
      }
      interval_set<uint64_t> both;
      both.intersection_of(zeroed, written);
      zeroed.subtract(both);
      for (auto [off, len] : zeroed) {
        parts[off] = Part{len};
      }
      const uint64_t before = end;
      end = std::max(end, written.empty() ? 0 : written.range_end());
      for (auto& [off, part] : parts) {
        if (part.data.length()) {
          op.write(off, part.data);
          op.set_op_flags2(LIBRADOS_OP_FLAG_FADVISE_SEQUENTIAL | LIBRADOS_OP_FLAG_FADVISE_NOCACHE);
        } else if (off + part.len < end) {
          op.zero(off, part.len);
        } else {
          // Nothing comes after it. An object that is not as long as this needs no op
          if (off == 0 && hides) {
            op.create(false);
            op.truncate(0);
          } else if (off == 0) {
            op.remove();
            shape = guard ? shape : "delete-old-snapc";
          } else if (off < before) {
            op.truncate(off);
          }
          end = off;
        }
      }
      if (op.size() == size_t(guard)) {
        continue;
      }
      there = end > 0 || hides;
    }
    // If another copy or a client was first, it may still not have come as far as the next snapshot
    co_await a.r.write(c, to.objects[n], shape, std::move(op), SendOptions{.snapc = contexts[i]});
  }
}

/// The write that found its object not copied yet: with a copyup, but there is nothing left to copy
Awaitable<> after_copy(Image& to, Client& c, int n, Change ch)
{
  WOp op;
  cls_client::sparse_copyup(&op, map<uint64_t, uint64_t>(), bufferlist());
  to.hint(op);
  to.add(op, ch, false, false);
  co_await to.a.r.write(c, to.objects[n], "copyup-after-migration", std::move(op),
                        SendOptions{.snapc = to.snaps.snapc});
}

Awaitable<> rbd_deep_copy(Actor& a)
{
  const string name = a.text(6);
  const int count = a.rand(1, 5);
  const uint64_t size = a.pick({65536ul, 262144ul});
  Image from(a, name + "s", count, size), to(a, name + "d", count, size);
  vector<SnapContext> contexts;
  for (int i = a.rand(1, 3); i > 0; --i) {
    co_await fill(from, a.client(), 60);
    co_await discard(from, a.client());
    co_await from.snaps.create();
  }
  co_await fill(from, a.client(), 60);
  contexts.push_back(to.snaps.snapc);
  while (to.snaps.live.size() < from.snaps.live.size() && !a.r.stopping()) {
    co_await to.snaps.create();
    contexts.push_back(to.snaps.snapc);
  }
  const bool migration = a.chance(0.6), of_clone = a.chance(0.3);
  to.overlap = migration ? count : 0;
  {
    const SendOptions now{.snapc = to.snaps.snapc};
    // An object that has not been copied yet has an older snapshot context, or none
    auto write = [&] (Client& c, int n, Change ch) -> Awaitable<> {
      WOp op;
      cls_client::assert_snapc_seq(&op, now.snapc.seq, cls::rbd::ASSERT_SNAPC_SEQ_LE_SNAPSET_SEQ);
      to.add(op, ch, true, false);
      const bool empty = ch.m == Mod::nothing;
      const char *shape = empty ? "snapc-seq-guard-zero-write" : "snapc-seq-guard-write";
      auto reply = co_await a.r.write(c, to.objects[n], shape, std::move(op), now);
      if (reply.rc == -ERANGE) {
        co_await copy_object(a, from, to, contexts, n, true, of_clone);
        if (!empty) {
          co_await after_copy(to, c, n, ch);
        }
      }
    };
    Step step = [&] (Client& c) -> Awaitable<> {
      const int n = to.any_object();
      co_await write(c, n, to.any_change(n));
    };
    Group g(a.r);
    for (int n = 0; n < count; ++n) {
      // librbd/operation/MigrateRequest.cc: an empty write to each object has it copied
      g.start(migration ? write(a.client(), n, Change())
                        : copy_object(a, from, to, contexts, n, false, of_clone));
    }
    if (migration) {
      g.start(crowd(a, 3, a.rand(20, 60), step));
    }
    co_await g.wait();
  }
  for (auto& o : to.objects) {
    ROp list;
    list.list_snaps(nullptr, nullptr);
    co_await a.r.read(a.client(), o, "list-snaps", std::move(list),
                      SendOptions{.snap = CEPH_SNAPDIR});
  }
  co_await retire_image(to);
  co_await retire_image(from);
}

} // anonymous namespace

void add_rbd_actors(vector<ActorType>& types)
{
  types.push_back({"rbd-image", 14, ActorType::overwrites, rbd_image});
  types.push_back({"rbd-clone", 14, ActorType::overwrites, rbd_clone});
  types.push_back({"rbd-queue-depth", 6, ActorType::overwrites, rbd_queue_depth});
  types.push_back({"rbd-deep-copy", 5, ActorType::overwrites, rbd_deep_copy});
  add_rbd_meta_actors(types);
}

} // namespace client_ops
