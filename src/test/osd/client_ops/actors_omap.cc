// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:nil -*-
// vim: ts=8 sw=2 sts=2 expandtab

/*
 * ceph_test_rados_client_ops: small databases in omap that clients outside
 * RBD, CephFS and RGW keep: ceph-csi, the NVMe-oF gateway, cephfs-mirror, and
 * the forms of these ops that librados users have.
 */

#include <boost/endian/conversion.hpp>

#include "Actors.h"

namespace client_ops {

using std::string;
using std::vector;

namespace {

/*
 * ceph-csi internal/util/reftracker: a count in the data, who holds a
 * reference in omap, and the version of the object to find out about others.
 */
Awaitable<> csi_reftracker(Actor& a)
{
  auto o = a.meta_object("csi.volume.rt-backingsnapshot", a.pick({"", "csi", "tenant-1"}));
  auto count_bl = [] (uint32_t n) {
    const uint32_t be = boost::endian::native_to_big(n);
    bufferlist bl;
    bl.append(reinterpret_cast<const char*>(&be), sizeof(be));
    return bl;
  };
  std::set<string> holders;     // of a reference, unless another client was faster
  Step step = [&] (Client& c) -> Awaitable<> {
    std::map<string, bufferlist> refs;
    std::set<string> keys;
    for (int i = a.rand(1, 5); i > 0; --i) {
      const string k = "volume" + std::to_string(a.rand(0, 20));
      refs[k] = a.bl(a.chance(0.2) ? string("\1", 1) : string("\0", 1));
      keys.insert(k);
    }
    // It asks for the version first, and does the rest for that version
    ROp ver;
    ver.getxattr("csi.ceph.com/rt-version", nullptr, nullptr);
    auto v = co_await a.r.read(c, o, "getxattr-one", std::move(ver));
    if (v.rc < 0) {
      WOp op;
      op.create(true);
      op.setxattr("csi.ceph.com/rt-version", count_bl(1));
      op.omap_set(refs);
      op.write_full(count_bl(refs.size()));
      if (co_await a.r.write(c, o, "csi-reftracker-init", std::move(op))) {
        holders = keys;
      }
      co_return;
    }
    const bool add = a.chance(0.5);
    if (!add && a.chance(0.4) && !holders.empty()) {
      keys = holders;           // the last ones: the object goes with them
    }
    ROp op;
    op.assert_version(v.version);
    op.read(0, 4, nullptr, nullptr);
    op.omap_get_vals_by_keys(keys, nullptr, nullptr);
    auto r = co_await a.r.read(c, o, "csi-assert-ver-read-omap", std::move(op));
    if (r.rc < 0 || r.outs[1].length() != 4) {
      co_return;                // ERANGE: somebody was faster. It tries again.
    }
    uint32_t be;
    r.outs[1].cbegin().copy(4, reinterpret_cast<char*>(&be));
    const uint32_t count = boost::endian::big_to_native(be);
    auto have = r.get<std::map<string, bufferlist>>(2);
    const uint32_t known = have ? have->size() : 0;

    WOp w;
    w.assert_version(v.version);
    if (add) {
      w.write_full(count_bl(count + refs.size() - known));
      w.omap_set(refs);
      if (co_await a.r.write(c, o, "assert-ver-writefull-omap-set", std::move(w))) {
        holders.merge(keys);
      }
    } else if (count <= known) {
      w.remove();
      co_await a.r.write(c, o, "assert-ver-delete", std::move(w));
    } else {
      w.write_full(count_bl(count - known));
      w.omap_rm_keys(keys);
      w.omap_set({{"mask" + std::to_string(a.rand(0, 3)), a.bl(string("\1", 1))}});
      if (co_await a.r.write(c, o, "assert-ver-writefull-omap-rm-set", std::move(w))) {
        std::erase_if(holders, [&] (auto& k) { return keys.count(k); });
      }
    }
  };
  co_await crowd(a, a.rand(1, 4), a.rand(30, 150), step);
  co_await a.r.retire(o);
}

/*
 * NVMe-oF gateway control/state.py: the state of a group of gateways. Each
 * change compares the version key and sets it one higher.
 */
Awaitable<> nvmeof_state(Actor& a)
{
  auto o = a.meta_object("nvmeof.group1.state", a.pick({"", "nvmeof"}));
  const string version_key = "omap_version";
  auto number = [&] (int n) { return a.bl(std::to_string(n)); };
  Step step = [&] (Client& c) -> Awaitable<> {
    ROp op;
    op.omap_get_vals2("", 1000, nullptr, nullptr, nullptr);
    auto r = co_await a.r.read(c, o, "omap-single-ops", std::move(op));
    if (r.rc < 0) {
      WOp w;
      w.create(true);
      w.omap_set({{version_key, number(1)}});
      co_await a.r.write(c, o, "create-omap", std::move(w));
      co_return;
    }
    auto state = r.get<std::map<string, bufferlist>>(0);
    int version = 0;
    if (auto v = state->find(version_key); v != state->end()) {
      version = atoi(v->second.to_str().c_str());
    }
    std::map<string, std::pair<bufferlist, int>> same;
    same[version_key] = {number(version), LIBRADOS_CMPXATTR_OP_EQ};
    const string key = "namespace_nqn" + std::to_string(a.rand(0, 5)) + "_" +
      std::to_string(a.rand(1, 20));
    switch (a.rand(0, 9)) {
    case 0: {
      // two requests: there may be readers in between
      WOp clear;
      clear.omap_clear();
      co_await a.r.write(c, o, "nvmeof-reset", std::move(clear));
      WOp first;
      first.omap_set({{version_key, number(1)}});
      co_await a.r.write(c, o, "nvmeof-reset", std::move(first));
      break;
    }
    case 1: case 2: case 3: {
      WOp w;
      w.omap_cmp(same, nullptr);
      w.omap_rm_keys({key});
      w.omap_set({{version_key, number(version + 1)}});
      co_await a.r.write(c, o, "omap-cmp-rm", std::move(w));
      break;
    }
    default: {
      WOp w;
      w.omap_cmp(same, nullptr);
      w.omap_set({{key, a.bl("{\"nsid\": " + a.text(a.rand(50, 500)) + "}")}});
      w.omap_set({{version_key, number(version + 1)}});
      co_await a.r.write(c, o, "omap-cmp-set", std::move(w));
      break;
    }
    }
  };
  co_await crowd(a, a.rand(1, 4), a.rand(30, 150), step);
  co_await a.r.retire(o);
}

/// All forms of omap ops, on objects with small and large omaps
Awaitable<> omap_forms(Actor& a)
{
  auto o = somewhere(a, a.meta, "omap");
  const vector<ObjectRef> all{o};
  Snaps snaps(a, a.meta);
  const int range = a.pick({20, 200, 3000});
  auto key = [&] {
    char buf[20];
    snprintf(buf, sizeof(buf), "k%05d", int(a.rand(0, range)));
    return string(buf) + (a.chance(0.1) ? string("\0x", 2) : "");
  };
  // of all keys, of some, of one, or of none before, between and after them
  auto prefix = [&] {
    return a.chance(0.8) ? key().substr(0, a.rand(1, 6))
      : string(a.pick({"a", "k0:", "k00000~", "x"}));
  };
  auto keys = [&] (int most) {
    std::set<string> s;
    for (int i = a.rand(1, most); i > 0; --i) {
      s.insert(key());
    }
    return s;
  };
  auto values = [&] (int most) {
    std::map<string, bufferlist> m;
    for (auto& k : keys(most)) {
      m[k] = a.bl(a.text(a.chance(0.05) ? a.rand(1000, 9000) : a.rand(0, 100)));
    }
    return m;
  };
  Step step = [&] (Client& c) -> Awaitable<> {
    SendOptions so;
    so.snapc = snaps.snapc;
    SendOptions ro;
    if (!snaps.live.empty() && a.chance(0.3)) {
      ro.snap = a.pick(snaps.live);
    }
    switch (a.rand(0, 23)) {
    case 0: case 1: {
      WOp op;
      op.omap_set(values(range / 4 + 1));
      co_await a.r.write(c, o, "omap-single-ops", std::move(op), so);
      break;
    }
    case 2: {
      WOp op;
      op.omap_rm_keys(keys(10));
      co_await a.r.write(c, o, "omap-single-ops", std::move(op), so);
      break;
    }
    case 3: {
      // cephfs-mirror: the same keys more than once, the last value counts
      WOp op;
      for (int i = a.rand(2, 6); i > 0; --i) {
        op.omap_set(values(8));
      }
      if (a.chance(0.5)) {
        op.omap_rm_keys(a.chance(0.3) ? std::set<string>() : keys(8));
      }
      co_await a.r.write(c, o, "omap-multi-set", std::move(op), so);
      break;
    }
    case 4: {
      WOp op;
      op.omap_set_header(a.bl(a.text(a.rand(0, 200))));
      co_await a.r.write(c, o, "omap-set-header", std::move(op), so);
      break;
    }
    case 5: case 6: {
      WOp op;
      auto from = key(), to = key();
      if (to < from) {
        std::swap(from, to);
      }
      op.omap_rm_range(from, to);
      co_await a.r.write(c, o, "omap-rm-key-range", std::move(op), so);
      break;
    }
    case 7: {
      WOp op;
      op.create(a.chance(0.3));
      if (a.meta.overwrites) {
        op.write(a.rand(0, 3) * 4096, a.data_of(a.rand(1, 10000)));
      } else {
        op.write_full(a.data_of(a.rand(1, 10000)));
      }
      op.setxattr("attr", a.bl(a.text(30)));
      op.omap_set_header(a.bl(a.text(20)));
      op.omap_set(values(20));
      co_await a.r.write(c, o, "data-xattr-omap", std::move(op), so);
      break;
    }
    case 8: {
      WOp op;
      op.omap_clear();
      if (a.chance(0.7)) {
        op.omap_set(values(30));
      }
      if (a.chance(0.3)) {
        op.omap_set_header(a.bl(a.text(20)));
      }
      co_await a.r.write(c, o, "nvmeof-reset", std::move(op), so);
      break;
    }
    case 9: {
      // set and removed in one op, in both orders
      WOp op;
      auto from = key();
      op.omap_set(values(20));
      op.omap_rm_range(from, from + "~");
      op.omap_set(values(5));
      op.omap_rm_keys(keys(5));
      co_await a.r.write(c, o, "omap-multi-set", std::move(op), so);
      break;
    }
    case 10: {
      if (a.chance(0.3)) {
        WOp op;
        op.remove();
        co_await a.r.write(c, o, "delete", std::move(op), so);
      }
      break;
    }
    case 11: {
      ROp op;
      std::map<string, std::pair<bufferlist, int>> cmp;
      for (auto& k : keys(3)) {
        cmp[k] = {a.bl(a.text(3)), a.pick({LIBRADOS_CMPXATTR_OP_EQ, LIBRADOS_CMPXATTR_OP_LT,
                                           LIBRADOS_CMPXATTR_OP_GT})};
      }
      op.omap_cmp(cmp, nullptr);
      op.omap_get_vals2("", 10, nullptr, nullptr, nullptr);
      co_await a.r.read(c, o, "omap-cmp-read", std::move(op), ro);
      break;
    }
    case 12: case 13: {
      ROp op;
      op.omap_get_keys2(a.chance(0.3) ? "" : key(), a.rand(1, 1000), nullptr, nullptr, nullptr);
      co_await a.r.read(c, o, "omap-get-keys", std::move(op), ro);
      break;
    }
    case 14: {
      // everything, page by page, while others change it
      string after;
      for (int page = 0; page < 20; ++page) {
        ROp op;
        op.omap_get_vals2(after, a.pick({1, 7, 100, 1000}), nullptr, nullptr, nullptr);
        auto r = co_await a.r.read(c, o, "omap-single-ops", std::move(op), ro);
        auto m = r.get<std::map<string, bufferlist>>(0);
        if (!m || m->empty()) {
          break;
        }
        after = m->rbegin()->first;
      }
      break;
    }
    case 21: {
      // ceph-csi lists the keys that start with something; the search may start anywhere
      ROp op;
      op.omap_get_vals2(a.chance(0.5) ? "" : key(), prefix(), a.pick({1, 7, 100, 1000}), nullptr,
                        nullptr, nullptr);
      co_await a.r.read(c, o, "omap-get-vals-prefix", std::move(op), ro);
      break;
    }
    case 22: {
      // cephfs-mirror: find them page by page, and delete what was found
      const string with = prefix();
      string after;
      for (bool more = true; more && !a.r.stopping(); ) {
        ROp op;
        op.omap_get_vals2(after, with, a.pick({3, 256}), nullptr, nullptr, nullptr);
        auto reply = co_await a.r.read(c, o, "omap-get-vals-prefix", std::move(op));
        auto page = reply.get<OmapPage>(0);
        if (!page || page->vals.empty()) {
          break;
        }
        std::set<string> found;
        for (auto& [k, v] : page->vals) {
          found.insert(k);
        }
        after = *found.rbegin();
        more = page->more;
        WOp rm;
        rm.omap_rm_keys(found);
        co_await a.r.write(c, o, "omap-rm", std::move(rm), so);
      }
      break;
    }
    case 15: case 16: {
      ROp op;
      op.omap_get_vals_by_keys(keys(30), nullptr, nullptr);
      co_await a.r.read(c, o, "omap-single-ops", std::move(op), ro);
      break;
    }
    case 17: case 18: {
      // what ceph_test_rados reads
      ROp op;
      if (a.chance(0.5)) {
        op.read(0, 65536, nullptr, nullptr);
      } else {
        op.sparse_read(0, 65536, nullptr, nullptr, nullptr);
      }
      op.omap_get_vals_by_keys(keys(5), nullptr, nullptr);
      op.omap_get_keys2("", 50, nullptr, nullptr, nullptr);
      op.omap_get_vals2("", 50, nullptr, nullptr, nullptr);
      op.omap_get_header(nullptr, nullptr);
      op.getxattrs(nullptr, nullptr);
      co_await a.r.read(c, o, "ctr-read-attrs-omap", std::move(op), ro);
      break;
    }
    case 19: {
      if (snaps.live.size() < 3) {
        co_await snaps.create();
      }
      break;
    }
    case 20: {
      if (!snaps.live.empty()) {
        WOp op;
        op.selfmanaged_snap_rollback(a.pick(snaps.live));
        co_await a.r.write(c, o, "rollback", std::move(op), so);
      }
      break;
    }
    default: {
      WOp op;
      op.omap_set(values(3));
      co_await a.r.write(c, o, "omap-single-ops", std::move(op), so);
      break;
    }
    }
  };
  co_await crowd(a, a.rand(1, 5), a.rand(50, 250), step);
  co_await a.r.retire(o, snaps.snapc);
  co_await snaps.remove_all(all);
}

/*
 * A directory with very many files, or the index of a bucket: more keys and bytes than fit in one
 * answer, in one push of a recovery or in one part of a COPY_FROM.
 */
Awaitable<> omap_large(Actor& a)
{
  auto o = a.meta_object("large"), target = a.meta_object("large.copy");
  const vector<ObjectRef> all{o};
  Snaps snaps(a, a.meta);
  const int range = a.pick({10000, 20000, 40000});
  const int value = a.pick({20, 100, 400});
  auto key = [&] (int n) { return fmt::format("name{:06}_head", n); };
  auto some = [&] (int first, int count, int step) {
    std::map<string, bufferlist> m;
    const string v = a.text(value);
    for (int i = 0; i < count; ++i) {
      m[key(first + i * step)] = a.bl(std::to_string(i) + v);
    }
    return m;
  };
  auto fill = [&] (Client& c) -> Awaitable<> {
    // Several commits in flight, each as large as one may be
    Pipeline p(a.r);
    const int count = a.pick({1000, 5000});
    for (int first = 0; first < range; first += count) {
      WOp op;
      op.omap_set_header(a.bl(a.text(100)));
      op.omap_set(some(first, count, 1));
      p.add(a.r.write(c, o, "mds-dir-commit-full", std::move(op),
                      SendOptions{.snapc = snaps.snapc}));
    }
    co_await p.wait();
  };
  co_await fill(a.client());
  Step step = [&] (Client& c) -> Awaitable<> {
    const SendOptions so{.snapc = snaps.snapc};
    WOp op;
    switch (a.rand(0, 12)) {
    case 0: case 1: case 2: {
      op.omap_set(some(a.rand(0, range), a.rand(1, 1000), a.rand(1, 5)));
      co_await a.r.write(c, o, "omap-set", std::move(op), so);
      break;
    }
    case 3: {
      std::set<string> keys;
      for (int i = a.rand(1, 2000), n = a.rand(0, range); i > 0; --i) {
        keys.insert(key(n + i * 2));
      }
      op.omap_rm_keys(keys);
      co_await a.r.write(c, o, "omap-rm", std::move(op), so);
      break;
    }
    case 4: {
      const int from = a.rand(0, range);
      op.omap_rm_range(key(from), key(from + a.rand(1, range / 4)));
      co_await a.r.write(c, o, "omap-rm-key-range", std::move(op), so);
      break;
    }
    case 5: case 6: case 7: {
      // All there is. The OSD decides how much it returns at a time
      SendOptions ro;
      if (!snaps.live.empty() && a.chance(0.3)) {
        ro.snap = a.pick(snaps.live);
      }
      string after = a.chance(0.5) ? "" : key(a.rand(0, range));
      for (bool more = true; more && !a.r.stopping(); ) {
        ROp r;
        r.omap_get_vals2(after, uint64_t(-1), nullptr, nullptr, nullptr);
        auto reply = co_await a.r.read(c, o, "omap-get-vals", std::move(r), ro);
        auto page = reply.get<OmapPage>(0);
        if (!page || page->vals.empty()) {
          break;
        }
        after = page->vals.rbegin()->first;
        more = page->more;
      }
      break;
    }
    case 8: {
      op.copy_from(o->name, c.ioctx(a.meta, o->nspace, o->locator), 0, 0);
      co_await a.r.copy(c, target, o, "copy-from", std::move(op));
      break;
    }
    case 9: {
      ROp r;
      r.omap_get_vals2(key(a.rand(0, range)), 1000, nullptr, nullptr, nullptr);
      co_await a.r.read(c, target, "omap-get-vals", std::move(r));
      break;
    }
    case 10:
      if (snaps.live.empty()) {
        co_await snaps.create();
      } else {
        co_await snaps.remove(0, all);
      }
      break;
    case 11:
      if (a.chance(0.3)) {
        op.omap_clear();
        co_await a.r.write(c, o, "omap-single-ops", std::move(op), so);
        co_await fill(c);
      }
      break;
    default:
      op.setxattr("attr", a.bl(a.text(30)));
      co_await a.r.write(c, o, "setxattrs", std::move(op), so);
      break;
    }
  };
  co_await crowd(a, a.rand(1, 3), a.rand(10, 40), step);
  co_await a.r.retire(target);
  co_await a.r.retire(o, snaps.snapc);
  co_await snaps.remove_all(all);
}

} // anonymous namespace

void add_omap_actors(vector<ActorType>& types)
{
  types.push_back({"csi-reftracker", 2, ActorType::omap, csi_reftracker});
  types.push_back({"nvmeof-state", 2, ActorType::omap, nvmeof_state});
  types.push_back({"omap", 4, ActorType::omap, omap_forms});
  types.push_back({"omap-large", 1, ActorType::omap, omap_large});
}

} // namespace client_ops
