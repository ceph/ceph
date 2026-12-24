// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:nil -*-
// vim: ts=8 sw=2 sts=2 expandtab

/*
 * ceph_test_rados_client_ops: rare forms of reads and writes of data that the
 * other activities do not send, and whole-object copies.
 */

#include "Actors.h"

namespace client_ops {

using std::string;
using std::vector;

namespace {

/*
 * An object of a CephFS file. Reads and writes carry the truncation that the
 * client knows of. The object may see it first with a write or a read, and the
 * MDS's TRIMTRUNC may come before or after them.
 */
Awaitable<> truncated_data(Actor& a)
{
  const uint64_t size = a.pick({65536ul, 262144ul});
  auto o = somewhere(a, a.data, "truncated");
  const vector<ObjectRef> all{o};
  Snaps snaps(a, a.data);
  uint32_t seq = 1;
  uint64_t tsize = -1ull;
  std::map<uint64_t, std::pair<uint32_t, uint64_t>> at;         ///< both, of each snapshot
  Step step = [&] (Client& c) -> Awaitable<> {
    SendOptions so;
    so.snapc = snaps.snapc;
    const uint64_t page = a.rand(0, size / 4096 - 1) * 4096;
    switch (a.rand(0, 13)) {
    case 0: {
      ++seq;
      tsize = a.chance(0.3) ? a.rand(0, size / 4096) * 4096 : a.rand(0, size);
      if (a.chance(0.7)) {
        WOp op;
        op.raw().add_op(CEPH_OSD_OP_TRIMTRUNC);
        op.truncated(seq, tsize);
        so.flags = librados::OPERATION_FULL_FORCE;      // of the MDS
        if (a.chance(0.7)) {
          so.mtime = ceph::real_time{};         // it keeps the time that the object has
        }
        co_await a.r.write(c, o, "trimtrunc", std::move(op), so);
      }
      break;
    }
    case 1: case 2: case 3: {
      WOp op;
      const uint64_t len = std::min<uint64_t>(size - page, a.rand(1, 16) * 4096);
      op.write(page, a.data_of(len));
      op.truncated(seq, tsize);
      co_await a.r.write(c, o, "write-truncseq-new", std::move(op), so);
      break;
    }
    case 4: {
      // the kernel's encrypted files: a page that a snapshot of them had
      if (snaps.snapc.seq == 0) {
        break;
      }
      WOp op;
      op.write(page, a.data_of(4096));
      op.truncated(seq, tsize);
      so.snapc = SnapContext(snaps.snapc.seq, {});
      co_await a.r.write(c, o, "write-llblock", std::move(op), so);
      break;
    }
    case 5: {
      // several small holes, one after another
      Pipeline p(a.r);
      uint64_t off = page;
      for (int i = a.rand(2, 6); i > 0 && off < size; --i) {
        const uint64_t len = std::min<uint64_t>(size - off, a.rand(1, 8192));
        WOp op;
        op.zero(off, len);
        p.add(a.r.write(c, o, "zero-striped", std::move(op), so));
        off += len + a.rand(0, 20000);
      }
      co_await p.wait();
      break;
    }
    case 6:
      if (snaps.live.size() < 3 && a.chance(0.5)) {
        if (auto s = co_await snaps.create()) {
          at[*s] = {seq, tsize};
        }
      }
      break;
    case 7: case 8: {
      ROp op;
      op.read(a.rand(0, 1) * page, size, nullptr, nullptr);
      op.truncated(seq, tsize);
      co_await a.r.read(c, o, "read-trunc", std::move(op));
      break;
    }
    case 9: {
      ROp op;
      op.sparse_read(0, size, nullptr, nullptr, nullptr);
      op.truncated(seq, tsize);
      co_await a.r.read(c, o, "sparse-read-whole", std::move(op));
      break;
    }
    default: {
      // the end of a file is not aligned
      SendOptions ro;
      uint32_t last_seq = seq;
      uint64_t end = tsize;
      if (!snaps.live.empty() && a.chance(0.2)) {
        const uint64_t snap = a.pick(snaps.live);
        ro.snap = snap;
        last_seq = at[snap].first;
        end = at[snap].second;
      }
      const uint64_t from = a.chance(0.5) && end < size ? end / 4096 * 4096 : page;
      ROp op;
      op.read(from, a.rand(1, 4096), nullptr, nullptr);
      op.truncated(last_seq, end);
      co_await a.r.read(c, o, "read-trunc-unaligned-tail", std::move(op), ro);
      break;
    }
    }
  };
  co_await crowd(a, a.rand(1, 5), a.rand(50, 250), step);
  co_await a.r.retire(o, snaps.snapc);
  co_await snaps.remove_all(all);
}

/// Reads and writes of any kind on one object
Awaitable<> data_forms(Actor& a)
{
  const uint64_t size = a.pick({65536ul, 262144ul, 1048576ul});
  auto o = somewhere(a, a.data, "data");
  const vector<ObjectRef> all{o};
  Snaps snaps(a, a.data);
  vector<SnapContext> older{SnapContext()};
  Step step = [&] (Client& c) -> Awaitable<> {
    SendOptions so, ro;
    so.snapc = snaps.snapc;
    if (!snaps.live.empty() && a.chance(0.3)) {
      ro.snap = a.pick(snaps.live);
    }
    const uint64_t unit = a.pick({1ul, 512ul, 4096ul, 16384ul});
    const uint64_t off = a.rand(0, size / unit - 1) * unit;
    const uint64_t len = std::min<uint64_t>(size - off, a.rand(1, 65536 / unit) * unit);
    switch (a.rand(0, 19)) {
    case 0: case 1: {
      // A read that waits for the writes before it: only the primary can
      ro.flags = librados::OPERATION_ORDER_READS_WRITES;
      ROp op;
      if (a.chance(0.2)) {
        op.stat2(nullptr, nullptr, nullptr);
      }
      op.read(off, len, nullptr, nullptr);
      co_await a.r.read(c, o, "read-rwordered", std::move(op), ro);
      break;
    }
    case 2: case 3: {
      const size_t chunk = a.pick({0ul, 512ul, 4096ul});
      const uint64_t start = chunk ? off / chunk * chunk : off;
      const uint64_t count = chunk ? std::max(len / chunk, 1ul) * chunk : len;
      ROp op;
      if (a.chance(0.5)) {
        op.read(start, count, nullptr, nullptr);
      }
      bufferlist seed;
      const auto type = a.pick({LIBRADOS_CHECKSUM_TYPE_CRC32C, LIBRADOS_CHECKSUM_TYPE_XXHASH32,
                                LIBRADOS_CHECKSUM_TYPE_XXHASH64});
      if (type == LIBRADOS_CHECKSUM_TYPE_XXHASH64) {
        encode(ceph_le64(a.rand(0, 1000)), seed);
      } else {
        encode(ceph_le32(a.rand(0, 1000)), seed);
      }
      op.checksum(type, seed, start, count, chunk, nullptr, nullptr);
      co_await a.r.read(c, o, "checksum", std::move(op), ro);
      break;
    }
    case 4: {
      ROp op;
      op.sparse_read(0, size, nullptr, nullptr, nullptr);
      co_await a.r.read(c, o, "sparse-read-whole", std::move(op), ro);
      break;
    }
    case 5: {
      // rgw: the parts of a copied object, holes left out
      Pipeline p(a.r);
      so.flags = librados::OPERATION_FULL_TRY;
      for (uint64_t at = 0; at < size; at += size / 4) {
        if (a.chance(0.6)) {
          WOp op;
          op.write(at, a.data_of(std::min<uint64_t>(size / 4, a.rand(1, 65536))));
          p.add(a.r.write(c, o, "write-prealloc-sparse", std::move(op), so));
        }
      }
      co_await p.wait();
      break;
    }
    case 6: {
      // to larger than it is, and beyond that
      WOp op;
      const uint64_t to = a.rand(0, size / 4096) * 4096;
      op.truncate(to);
      op.write(to + a.rand(0, 3) * 4096, a.data_of(a.rand(1, 20000)));
      co_await a.r.write(c, o, "write-then-truncate-up", std::move(op), so);
      break;
    }
    case 7: {
      // the reply to a write brings data only if the client asks for it
      if (a.data.erasure) {
        break;
      }
      WOp op;
      op.raw().read(off, a.chance(0.8) ? a.rand(1, 64) : 65, nullptr, nullptr, nullptr);
      op.write(off, a.data_of(len));
      so.flags = librados::OPERATION_RETURNVEC;
      co_await a.r.write(c, o, "write-read-compound", std::move(op), so);
      break;
    }
    case 8: {
      WOp op;
      op.call("hello", "write_return_data", a.chance(0.8) ? bufferlist() : a.bl("x"));
      so.flags = a.chance(0.7) ? int(librados::OPERATION_RETURNVEC) : 0;
      co_await a.r.write(c, o, "osd-call-wr", std::move(op), so);
      break;
    }
    case 9: {
      WOp op;
      op.remove();
      so.flags = a.pick({int(librados::OPERATION_FULL_TRY), int(librados::OPERATION_FULL_FORCE)});
      co_await a.r.write(c, o, "delete-full", std::move(op), so);
      break;
    }
    case 10: {
      if (a.chance(0.3)) {
        WOp op;
        op.remove();
        so.snapc = a.pick(older);
        co_await a.r.write(c, o, "delete-old-snapc", std::move(op), so);
      }
      break;
    }
    case 14:
      // A deep copy that was stopped starts again: each snapshot's data, the oldest first, with
      // the context of that time, to an object that has all of them
      if (snaps.live.empty() || a.chance(0.5)) {
        break;
      }
      for (size_t i = 0; i <= older.size() && !a.r.stopping(); ++i) {
        WOp op;
        op.write(off, a.data_of(len));
        op.zero(a.rand(0, size / unit - 1) * unit, unit);
        if (a.chance(0.3)) {
          op.truncate(a.rand(size / 2, size));
        }
        so.snapc = i < older.size() ? older[i] : snaps.snapc;
        co_await a.r.write(c, o, "deep-copy-write", std::move(op), so);
      }
      break;
    case 11:
      if (snaps.live.size() < 3 && a.chance(0.5)) {
        older.push_back(snaps.snapc);
        co_await snaps.create();
      }
      break;
    case 12: {
      // many extents, some of them over each other
      WOp op;
      for (int i = a.rand(2, 12); i > 0; --i) {
        const uint64_t at = a.rand(0, size / unit - 1) * unit;
        const uint64_t n = std::min<uint64_t>(size - at, a.rand(1, 8) * unit);
        switch (a.rand(0, 5)) {
        case 0: op.zero(at, n); break;
        case 1: op.truncate(at); break;
        case 2: op.writesame(at / 512 * 512, 4096, a.data_of(512)); break;
        default: op.write(at, a.data_of(n)); break;
        }
      }
      co_await a.r.write(c, o, "write-overlap", std::move(op), so);
      break;
    }
    case 13: {
      WOp op;
      op.append(a.data_of(a.rand(1, 5000)));
      if (o->world.head.size < 4 * size) {
        co_await a.r.write(c, o, "append", std::move(op), so);
      }
      break;
    }
    default: {
      WOp op;
      op.write(off, a.data_of(len));
      co_await a.r.write(c, o, "write-range", std::move(op), so);
      break;
    }
    }
  };
  co_await crowd(a, a.rand(1, 5), a.rand(50, 250), step);
  co_await a.r.retire(o, snaps.snapc);
  co_await snaps.remove_all(all);
}

/*
 * COPY_FROM, as "rados cp" and "rados cppool" send it, and as OSDs do to migrate a pool: data,
 * xattrs and omap of an object or of a snapshot of it, to one that is new, or that has other data
 * and snapshots of its own. Others write to both meanwhile. The OSD reads a large source in
 * pieces, and must notice when it is not the same any more.
 */
struct Copy {
  Actor& a;
  const bool omap = a.meta.supports_omap && a.chance(0.6);      ///< can only go where there is omap
  const Pool& pool = omap ? a.meta : a.data;
  const uint64_t size = !a.chance(0.15) ? a.pick({4096ul, 65536ul, 1048576ul})
    : a.rand(9, 20) << 20;              ///< more than osd_copyfrom_max_chunk
  const ObjectRef from = somewhere(a, pool, "from");
  const vector<ObjectRef> all_from{from};
  const vector<ObjectRef> to{somewhere(a, pool, "to0"), somewhere(a, pool, "to1")};
  Snaps snaps{a, pool}, to_snaps{a, pool};

  explicit Copy(Actor& a) : a(a) {}
  Awaitable<> fill(Client& c);
  Awaitable<> change(Client& c, ObjectRef o, const Snaps& s);
  Awaitable<> copy(Client& c, ObjectRef o);
  Awaitable<> step(Client& c);
};

Awaitable<> Copy::fill(Client& c)
{
  const uint64_t piece = 4 << 20;
  if (!pool.overwrites) {
    WOp op;
    op.write_full(a.data_of(size));
    co_await a.r.write(c, from, "writefull", std::move(op), SendOptions{.snapc = snaps.snapc});
    co_return;
  }
  Pipeline p(a.r);
  for (uint64_t off = 0; off < size; off += piece) {
    WOp op;
    op.write(off, a.data_of(std::min(size - off, piece)));
    p.add(a.r.write(c, from, "write-range", std::move(op), SendOptions{.snapc = snaps.snapc}));
  }
  co_await p.wait();
}

Awaitable<> Copy::change(Client& c, ObjectRef o, const Snaps& s)
{
  WOp op;
  const uint64_t off = a.rand(0, size - 1);
  if (pool.overwrites) {
    op.write(off, a.data_of(std::min<uint64_t>(size - off, a.rand(1, 65536))));
  } else {
    op.write_full(a.data_of(a.rand(1, size)));
  }
  if (a.chance(0.5)) {
    op.setxattr(("attr" + std::to_string(a.rand(0, 5))).c_str(), a.bl(a.text(a.rand(0, 500))));
  }
  if (omap) {
    op.omap_set_header(a.bl(a.text(20)));
    std::map<string, bufferlist> m;
    for (int i = a.rand(1, a.chance(0.1) ? 2000 : 20); i > 0; --i) {
      m["key" + std::to_string(a.rand(0, 3000))] = a.bl(a.text(a.rand(0, 50)));
    }
    op.omap_set(m);
  }
  co_await a.r.write(c, o, omap ? "data-xattr-omap" : "write-range", std::move(op),
                     SendOptions{.snapc = s.snapc});
}

Awaitable<> Copy::copy(Client& c, ObjectRef o)
{
  librados::IoCtx io = c.ioctx(pool, from->nspace, from->locator);
  uint64_t version = 0;
  if (!snaps.live.empty() && a.chance(0.4)) {
    io.snap_set_read(a.pick(snaps.live));
  } else if (a.chance(0.8)) {
    // as "rados cp" and cache tiers do: only if it is still that version
    ROp stat;
    stat.stat2(nullptr, nullptr, nullptr);
    const SendOptions ro{.flags = librados::OPERATION_ORDER_READS_WRITES};
    version = (co_await a.r.read(c, from, "stat-rwordered", std::move(stat), ro)).version;
  }
  WOp op;
  op.copy_from(from->name, io, version, 0);
  co_await a.r.copy(c, o, from, "copy-from", std::move(op), SendOptions{.snapc = to_snaps.snapc});
}

Awaitable<> Copy::step(Client& c)
{
  auto o = a.pick(to);
  switch (a.rand(0, 17)) {
  case 0: case 1: case 2: case 3: co_await change(c, from, snaps); break;
  case 4: case 5: co_await change(c, o, to_snaps); break;
  case 6: case 7: case 8: case 9: case 10: co_await copy(c, o); break;
  case 11: {
    // and what waits for it to end
    Pipeline p(a.r);
    auto ignore = [] (Awaitable<> f) -> Awaitable<Reply> {
      co_await std::move(f);
      co_return Reply();
    };
    p.add(ignore(copy(c, o)));
    for (int i = a.rand(1, 3); i > 0; --i) {
      p.add(ignore(a.chance(0.3) ? copy(c, o) : change(c, o, to_snaps)));
    }
    co_await p.wait();
    break;
  }
  case 12:
    if (snaps.live.size() < 3 && a.chance(0.7)) {
      co_await snaps.create();
    } else if (!snaps.live.empty()) {
      co_await snaps.remove(0, all_from);
    }
    break;
  case 13:
    if (to_snaps.live.size() < 3 && a.chance(0.7)) {
      co_await to_snaps.create();
    } else if (!to_snaps.live.empty()) {
      co_await to_snaps.remove(0, to);
    }
    break;
  case 14: {
    WOp rm;
    rm.remove();
    co_await a.r.write(c, o, "delete", std::move(rm), SendOptions{.snapc = to_snaps.snapc});
    break;
  }
  case 15:
    if (a.chance(0.5)) {
      WOp rm;
      rm.remove();
      co_await a.r.write(c, from, "delete", std::move(rm), SendOptions{.snapc = snaps.snapc});
    }
    co_await fill(c);
    break;
  default: {
    ROp r;
    r.read(a.rand(0, size / 4096) * 4096, 65536, nullptr, nullptr);
    co_await a.r.read(c, o, "read-range", std::move(r));
    break;
  }
  }
}

Awaitable<> object_copy(Actor& a)
{
  Copy x(a);
  co_await x.fill(a.client());
  const bool large = x.size > 1 << 20;
  Step step = [&x] (Client& c) { return x.step(c); };
  co_await crowd(a, a.rand(1, 5), large ? a.rand(10, 40) : a.rand(20, 150), step);
  co_await retire_all(a, x.to, x.to_snaps.snapc);
  co_await x.to_snaps.remove_all(x.to);
  co_await a.r.retire(x.from, x.snaps.snapc);
  co_await x.snaps.remove_all(x.all_from);
}

} // anonymous namespace

void add_data_actors(vector<ActorType>& types)
{
  types.push_back({"truncated-data", 4, ActorType::overwrites, truncated_data});
  types.push_back({"data", 6, ActorType::overwrites, data_forms});
  types.push_back({"object-copy", 3, ActorType::nothing, object_copy});
}

} // namespace client_ops
