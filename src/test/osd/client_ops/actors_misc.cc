// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:nil -*-
// vim: ts=8 sw=2 sts=2 expandtab

/*
 * ceph_test_rados_client_ops: activities that belong to no single client, and those that
 * mix the vectors of all of them on one object.
 */

#include "common/errno.h"

#include "Actors.h"

namespace client_ops {

using ceph::decode;
using ceph::encode;
using std::string;
using std::vector;
using namespace std::chrono_literals;

namespace {

struct MixState {
  Snaps snaps;
  uint64_t max_size;
  int left;
};

// One client's share of the ops on an object that several use at a time
Awaitable<> mix_task(Actor& a, ObjectRef o, MixState& s)
{
  const bool omap = o->pool.supports_omap;
  auto where = [&] {
    // mostly near the edges of what the OSD works in
    const uint64_t unit = a.pick({512ul, 4096ul, 16384ul, 65536ul});
    uint64_t off = a.rand(0, s.max_size / unit) * unit;
    if (a.chance(0.3)) {
      off += a.rand(1, unit - 1);
    }
    return std::min(off, s.max_size);
  };
  auto length = [&] {
    return a.chance(0.3) ? a.rand(1, 5000) : a.pick({512ul, 4096ul, 8192ul, 65536ul, 131072ul});
  };
  auto key = [&] { return "key" + std::to_string(a.rand(0, 40)); };
  auto attr = [&] { return "attr" + std::to_string(a.rand(0, 8)); };

  while (s.left-- > 0 && !a.r.stopping()) {
    Client& c = a.client();
    SendOptions so;
    so.snapc = s.snaps.snapc;
    SendOptions ro;
    if (!s.snaps.live.empty() && a.chance(0.3)) {
      ro.snap = a.pick(s.snaps.live);
    }
    switch (a.rand(0, omap ? 24 : 19)) {
    case 0: case 1: {
      WOp op;
      op.write(where(), a.data_of(length()));
      co_await a.r.write(c, o, "write-range", std::move(op), so);
      break;
    }
    case 2: {
      WOp op;
      for (int i = a.rand(2, 6); i > 0; --i) {
        op.write(where(), a.data_of(length()));
      }
      co_await a.r.write(c, o, "write-extents", std::move(op), so);
      break;
    }
    case 3: {
      WOp op;
      op.set_alloc_hint2(s.max_size, s.max_size, 0);
      op.write_full(a.data_of(a.rand(0, s.max_size)));
      co_await a.r.write(c, o, "writefull-hint", std::move(op), so);
      break;
    }
    case 4: {
      WOp op;
      op.append(a.data_of(length()));
      co_await a.r.write(c, o, "append", std::move(op), so);
      break;
    }
    case 5: {
      WOp op;
      op.zero(where(), length());
      co_await a.r.write(c, o, "zero-range", std::move(op), so);
      break;
    }
    case 6: {
      WOp op;
      op.assert_exists();
      op.truncate(where());
      co_await a.r.write(c, o, "guard-truncate", std::move(op), so);
      break;
    }
    case 7: {
      WOp op;
      op.writesame(where() & ~511ull, 512 * a.rand(1, 64), a.data_of(512));
      co_await a.r.write(c, o, "writesame", std::move(op), so);
      break;
    }
    case 8: {
      if (a.chance(0.5)) {
        WOp op;
        op.remove();
        co_await a.r.write(c, o, "delete", std::move(op), so);
      }
      break;
    }
    case 9: {
      WOp op;
      op.create(a.chance(0.5));
      op.set_alloc_hint2(s.max_size, s.max_size, 0);
      op.write_full(a.data_of(length()));
      op.setxattr(attr().c_str(), a.bl(a.text(20)));
      co_await a.r.write(c, o, "create-writefull-setxattrs", std::move(op), so);
      break;
    }
    case 10: {
      WOp op;
      op.remove();
      op.set_op_flags2(librados::OP_FAILOK);
      op.create(false);
      op.write_full(a.data_of(length()));
      for (int i = a.rand(0, 3); i > 0; --i) {
        op.setxattr(attr().c_str(), a.bl(a.text(a.rand(1, 300))));
      }
      co_await a.r.write(c, o, "replace", std::move(op), so);
      break;
    }
    case 11: {
      // Compare with what is there, or with something else
      const uint64_t off = where();
      const uint64_t len = a.rand(1, 8192);
      ROp r;
      r.read(off, len, nullptr, nullptr);
      auto reply = co_await a.r.read(c, o, "read-range", std::move(r));
      WOp op;
      auto expect = reply.rc >= 0 && a.chance(0.8) ? reply.outs[0] : a.data_of(len);
      op.cmpext(off, expect, nullptr);
      op.write(off, a.data_of(len));
      co_await a.r.write(c, o, "cmpext-write", std::move(op), so);
      break;
    }
    case 12: {
      // A guard that comes too late: nothing may stay of the write if it fails
      WOp op;
      op.write(where(), a.data_of(length()));
      op.cmpxattr(attr().c_str(), a.chance(0.8) ? LIBRADOS_CMPXATTR_OP_EQ : LIBRADOS_CMPXATTR_OP_NE,
                  a.bl(a.text(3)));
      op.write(where(), a.data_of(length()));
      co_await a.r.write(c, o, "guard-fail-mid", std::move(op), so);
      break;
    }
    case 13: {
      WOp op;
      for (int i = a.rand(1, 3); i > 0; --i) {
        if (a.chance(0.8)) {
          op.setxattr(attr().c_str(), a.bl(a.text(a.rand(0, 2000))));
        } else {
          op.rmxattr(attr().c_str());
        }
      }
      co_await a.r.write(c, o, "setxattrs", std::move(op), so);
      break;
    }
    case 14: {
      ROp op;
      op.stat2(nullptr, nullptr, nullptr);
      op.getxattrs(nullptr, nullptr);
      co_await a.r.read(c, o, "rgw-head-stat-aio", std::move(op), ro);
      break;
    }
    case 15: case 16: {
      ROp op;
      op.read(where(), length(), nullptr, nullptr);
      co_await a.r.read(c, o, ro.snap == CEPH_NOSNAP ? "read-range" : "read-snap",
                        std::move(op), ro);
      break;
    }
    case 17: {
      ROp op;
      for (int i = a.rand(2, 5); i > 0; --i) {
        if (a.chance(0.5)) {
          op.read(where(), length(), nullptr, nullptr);
        } else {
          op.sparse_read(where(), length(), nullptr, nullptr, nullptr);
        }
      }
      co_await a.r.read(c, o, "read-multi", std::move(op), ro);
      break;
    }
    case 18: {
      if (!s.snaps.live.empty() && a.chance(0.5)) {
        WOp op;
        op.selfmanaged_snap_rollback(a.pick(s.snaps.live));
        co_await a.r.write(c, o, "rollback", std::move(op), so);
      } else {
        ROp op;
        op.list_snaps(nullptr, nullptr);
        ro.snap = CEPH_SNAPDIR;
        co_await a.r.read(c, o, "list-snaps", std::move(op), ro);
      }
      break;
    }
    case 19: {
      ROp r;
      r.stat2(nullptr, nullptr, nullptr);
      auto reply = co_await a.r.read(c, o, "stat-plain", std::move(r));
      WOp op;
      op.assert_version(reply.version + (a.chance(0.1) ? 1 : 0));
      op.write(where(), a.data_of(length()));
      if (reply.version) {
        co_await a.r.write(c, o, "assert-ver-write", std::move(op), so);
      }
      break;
    }
    case 20: {
      WOp op;
      std::map<string, bufferlist> kv;
      for (int i = a.rand(1, 10); i > 0; --i) {
        kv[key()] = a.bl(a.text(a.rand(0, 500)));
      }
      op.omap_set(kv);
      if (a.chance(0.3)) {
        op.omap_set_header(a.bl(a.text(20)));
      }
      co_await a.r.write(c, o, "omap-set", std::move(op), so);
      break;
    }
    case 21: {
      WOp op;
      op.omap_rm_keys({key(), key()});
      co_await a.r.write(c, o, "omap-rm", std::move(op), so);
      break;
    }
    case 22: {
      WOp op;
      op.assert_exists();
      op.omap_set_header(a.bl(a.text(50)));
      op.omap_set({{key(), a.bl(a.text(30))}, {key(), a.bl(a.text(3000))}});
      op.omap_rm_keys({key()});
      co_await a.r.write(c, o, "mds-dir-commit-full", std::move(op), so);
      break;
    }
    case 23: {
      ROp op;
      op.omap_get_header(nullptr, nullptr);
      op.omap_get_vals2(a.chance(0.5) ? "" : key(), a.rand(1, 50), nullptr, nullptr, nullptr);
      co_await a.r.read(c, o, "omap-header-vals", std::move(op), ro);
      break;
    }
    case 24: {
      ROp op;
      op.omap_get_vals_by_keys({key(), key(), "none"}, nullptr, nullptr);
      op.omap_get_keys2(key(), 5, nullptr, nullptr, nullptr);
      co_await a.r.read(c, o, "omap-get-vals-by-keys", std::move(op), ro);
      break;
    }
    }
  }
}

Awaitable<> mix(Actor& a)
{
  MixState s{Snaps(a, a.data), a.pick({100000ul, 1ul << 20, 4ul << 20}), int(a.rand(50, 400))};
  auto o = somewhere(a, a.data, "obj");
  const vector<ObjectRef> all{o};
  const bool with_snaps = a.chance(0.6);
  for (int round = a.rand(1, 4); round > 0 && !a.r.stopping(); --round) {
    s.left = a.rand(20, 150);
    Group g(a.r);
    for (int i = a.rand(1, 5); i > 0; --i) {
      g.start(mix_task(a, o, s));
    }
    if (with_snaps) {
      // while the ops go on
      co_await s.snaps.create();
      if (s.snaps.live.size() > 2) {
        co_await s.snaps.remove(a.rand(0, s.snaps.live.size() - 1), all);
      }
    }
    co_await g.wait();
  }
  co_await a.r.retire(o, s.snaps.snapc);
  while (!s.snaps.live.empty()) {
    co_await s.snaps.remove(0, all);
  }
}

// cephfs-data-scan lists only the first objects of files, and of these only
// those that a scrub has not tagged. RGW and the tools list without a filter.
Awaitable<> listing(Actor& a)
{
  const string nspace = a.pick({"", "dir1"});
  const string tag = a.text(8);
  std::set<string> all, first, untagged;
  vector<ObjectRef> objects;
  SendOptions so;

  auto change = [&] (Client& c, ObjectRef o, bool is_first) -> Awaitable<> {
    all.insert(o->name);
    first.erase(o->name);
    untagged.erase(o->name);
    WOp op;
    switch (a.rand(0, 3)) {
    case 0:                             // the parent of an empty file
      op.create(false);
      op.setxattr("parent", a.bl(a.text(100)));
      co_await a.r.write(c, o, "cephfs-backtrace", std::move(op), so);
      break;
    case 1:
      if (a.data.overwrites) {
        op.write(0, a.data_of(a.rand(1, 100000)));
        co_await a.r.write(c, o, "write-range", std::move(op), so);
        break;
      }
      [[fallthrough]];
    case 2:
      op.write_full(a.data_of(a.rand(0, 20000)));
      co_await a.r.write(c, o, "writefull", std::move(op), so);
      break;
    case 3:
      op.remove();
      co_await a.r.write(c, o, "delete", std::move(op), so);
      all.erase(o->name);
      co_return;
    }
    // what is there now?
    bool tagged = false;
    ROp get;
    get.getxattrs(nullptr, nullptr);
    auto r = co_await a.r.read(c, o, "getxattrs", std::move(get));
    if (r.rc == 0) {
      std::map<string, bufferlist> attrs;
      auto p = r.outs[0].cbegin();
      decode(attrs, p);
      tagged = attrs.count("scrub_tag") && attrs["scrub_tag"].length() == 4 + tag.size() &&
        attrs["scrub_tag"].to_str().substr(4) == tag;
    }
    if (a.chance(0.4)) {
      const string value = a.chance(0.7) ? tag : a.text(8);
      bufferlist bl;
      encode(value, bl);
      WOp set;
      set.setxattr("scrub_tag", bl);
      co_await a.r.write(c, o, "setxattr", std::move(set), so);
      tagged = value == tag;
    }
    if (is_first) {
      first.insert(o->name);
      if (!tagged) {
        untagged.insert(o->name);
      }
    }
  };

  const string base = a.text(6);
  for (int i = a.rand(5, 60); i > 0; --i) {
    char name[60];
    snprintf(name, sizeof(name), "%s.%x.%08x", base.c_str(), unsigned(i / 2),
             unsigned(i % 2 ? a.rand(1, 3) : 0));
    objects.push_back(a.object(name, nspace));
  }
  auto is_first = [] (const ObjectRef& o) { return o->name.ends_with(".00000000"); };

  for (int round = a.rand(1, 5); round > 0 && !a.r.stopping(); --round) {
    {
      Group g(a.r);
      int in_flight = 0;
      for (auto& o : objects) {
        if (a.chance(0.6)) {
          g.start(change(a.client(), o, is_first(o)));
          if (++in_flight == 16) {
            in_flight = 0;
            co_await g.wait();
          }
        }
      }
      co_await g.wait();
    }

    // CephFS has a filter, and needs overwrites. RGW lists without one
    const int which = a.data.overwrites ? a.rand(0, 2) : 0;
    const auto& expected = which == 0 ? all : which == 1 ? first : untagged;
    bufferlist filter;
    if (which) {
      encode(string("cephfs.inode_tag"), filter);
      ENCODE_START(1, 1, filter);
      encode(which == 1 ? string() : tag, filter);
      ENCODE_FINISH(filter);
    }
    const string in_nspace = a.chance(0.3) ? string(LIBRADOS_ALL_NSPACES) : nspace;
    const int slices = a.pick({1, 1, 3, 8});
    const size_t page = a.pick({3ul, 100ul, 1000ul});
    std::multiset<string> listed;
    int rc = 0;
    Group g(a.r);
    // a coroutine per slice, like the workers of cephfs-data-scan
    auto slice = [&] (int n) -> Awaitable<> {
      Client& c = a.client();
      auto names = std::make_shared<vector<string>>();
      const int r = co_await a.r.blocking([&, names, n] {
        auto io = c.ioctx(a.data, in_nspace, "");
        try {
          if (slices == 1) {
            for (auto i = which ? io.nobjects_begin(filter) : io.nobjects_begin();
                 i != io.nobjects_end(); ++i) {
              names->push_back(i->get_oid());
            }
            return 0;
          }
        } catch (std::system_error& e) {
          return -e.code().value();
        }
        librados::ObjectCursor from, to;
        io.object_list_slice(io.object_list_begin(), io.object_list_end(), n, slices, &from, &to);
        while (from < to) {
          vector<librados::ObjectItem> items;
          librados::ObjectCursor next;
          const int r = io.object_list(from, to, page, filter, &items, &next);
          if (r < 0) {
            return r;
          }
          for (auto& i : items) {
            names->push_back(i.oid);
          }
          from = next;
        }
        return 0;
      });
      a.r.covered(which ? "pgnls-filter" : "pgnls", r);
      if (r < 0) {
        rc = r;
      }
      for (auto& name : *names) {
        if (name.starts_with(a.r.options.prefix) && name.find(base) != string::npos) {
          listed.insert(name);
        }
      }
    };
    for (int n = 0; n < slices; ++n) {
      g.start(slice(n));
    }
    co_await g.wait();
    if (rc < 0) {
      a.r.failure("listing pool " + a.data.name + " failed: " + cpp_strerror(rc));
      break;
    }
    const char *kind = which == 0 ? "" : which == 1 ? " as first object of a file"
      : " as not tagged";
    for (auto& name : expected) {
      if (listed.count(name) != 1) {
        a.r.failure(name + " is listed " + std::to_string(listed.count(name)) + " times in pool " +
                    a.data.name + kind);
      }
    }
    for (auto& name : listed) {
      if (!expected.count(name)) {
        a.r.failure(name + " should not be listed in pool " + a.data.name + kind);
      }
    }
  }
  co_await retire_all(a, objects);
}

} // anonymous namespace

void add_misc_actors(vector<ActorType>& types)
{
  types.push_back({"listing", 2, ActorType::nothing, listing});
  types.push_back({"mix", 10, ActorType::overwrites, mix});
}

} // namespace client_ops
