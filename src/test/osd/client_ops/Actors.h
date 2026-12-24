// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:nil -*-
// vim: ts=8 sw=2 sts=2 expandtab

/*
 * ceph_test_rados_client_ops: what the activities of several clients use.
 *
 * GCC 13 fails with an internal error when a braced list makes a container in
 * an expression with co_await. Give the container a name first.
 */

#pragma once

#include <algorithm>

#include "Runner.h"

namespace client_ops {

/// An object that may be in a namespace, and be placed by a key and not by its name
inline ObjectRef somewhere(Actor& a, const Pool& pool, const std::string& name)
{
  return a.r.object(pool, a.id + name, a.chance(0.2) ? "ns" + a.text(3) : "",
                    a.chance(0.15) ? a.text(8) : "");
}

/// Requests that are sent in the order of add(), without waiting for replies
class Pipeline {
  Group g;
  std::deque<Reply> replies;
  static Awaitable<> store(Awaitable<Reply> f, Reply& r) { r = co_await std::move(f); }
public:
  explicit Pipeline(Runner& r) : g(r) {}
  void add(Awaitable<Reply> f) { g.start(store(std::move(f), replies.emplace_back())); }
  /// All replies, in the order of add()
  Awaitable<std::deque<Reply>> wait() {
    co_await g.wait();
    co_return std::exchange(replies, {});
  }
};

/// What an OMAPGETVALS returns: Reply::get<OmapPage>()
struct OmapPage {
  std::map<std::string, bufferlist> vals;
  bool more = false;
  friend void decode(OmapPage& page, bufferlist::const_iterator& p) {
    using ceph::decode;
    decode(page.vals, p);
    decode(page.more, p);
  }
};

/// Several clients that take random steps of an activity until all are used
using Step = std::function<Awaitable<>(Client&)>;
inline Awaitable<> crowd_member(Actor& a, int& steps, const Step& step)
{
  Client& c = a.client();
  while (steps-- > 0 && !a.r.stopping()) {
    co_await step(c);
  }
}
inline Awaitable<> crowd(Actor& a, int clients, int steps, Step step)
{
  Group g(a.r);
  for (int i = 0; i < clients; ++i) {
    g.start(crowd_member(a, steps, step));
  }
  co_await g.wait();
}

/// Delete objects at the end, several at a time
inline Awaitable<> retire_all(Actor& a, std::vector<ObjectRef> objects,
                              SnapContext snapc = {})
{
  while (!objects.empty()) {
    Group g(a.r);
    for (int i = 0; i < 8 && !objects.empty(); ++i) {
      g.start(a.r.retire(objects.back(), snapc));
      objects.pop_back();
    }
    co_await g.wait();
  }
}

/// Snapshots of one image or directory tree: what its clients write with
struct Snaps {
  Actor& a;
  const Pool& pool;
  SnapContext snapc;
  std::vector<uint64_t> live;           ///< the oldest first
  bool removing = false;
  Event removed;

  Snaps(Actor& a, const Pool& pool) : a(a), pool(pool), removed(a.r.context()) {}

  Awaitable<std::optional<uint64_t>> create() {
    auto s = co_await a.r.create_snap(pool);
    if (s) {
      // Another client of the image may have made a later one meanwhile
      live.insert(std::upper_bound(live.begin(), live.end(), *s), *s);
      snapc.snaps.assign(live.rbegin(), live.rend());
      snapc.seq = std::max<uint64_t>(snapc.seq, *s);
    }
    co_return s;
  }
  /// objects: all that were written since the snapshot was made
  Awaitable<> remove(size_t which, std::vector<ObjectRef> objects) {
    co_await remove_id(live[which], objects);
  }
  /// For who had to wait after choosing it: false if another client was first
  Awaitable<bool> remove_id(uint64_t s, std::vector<ObjectRef> objects) {
    if (!std::erase(live, s)) {
      co_return false;
    }
    std::erase(snapc.snaps, snapid_t(s));
    while (removing) {
      co_await removed.wait();
    }
    removing = true;
    auto leaving = co_await a.r.remove_snap(pool, s, objects);
    removing = false;
    removed.notify();
    co_await a.r.wait_for_trim(std::move(leaving));
    co_return true;
  }
  Awaitable<> remove_all(std::vector<ObjectRef> objects) {
    while (!live.empty()) {
      co_await remove(0, objects);
    }
  }
};

} // namespace client_ops
