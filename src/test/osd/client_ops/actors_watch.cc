// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:nil -*-
// vim: ts=8 sw=2 sts=2 expandtab

/*
 * ceph_test_rados_client_ops: watch and notify, clients that are fenced, and a pool that is full.
 *
 * The model knows nothing of watches: they are not part of an object's state
 * that a request can see. What must hold is checked here.
 */

#include <list>
#include <mutex>

#include "cls/lock/cls_lock_client.h"
#include "cls/lock/cls_lock_ops.h"
#include "cls/version/cls_version_client.h"
#include "cls/version/cls_version_ops.h"
#include "common/errno.h"

#include "Actors.h"
#include "ClsHost.h"

namespace client_ops {

using std::string;
using std::vector;
using namespace std::chrono_literals;

namespace {

/// A watch of one client. RBD: librbd/Watcher.cc
struct Watch : librados::WatchCtx2 {
  Client& c;
  librados::IoCtx io;
  const string oid;
  const bufferlist answer;
  enum How { answers, late, silent } const how;
  std::chrono::seconds timeout{30};     ///< osd_client_watch_timeout
  uint64_t handle = 0;
  bool leaving = false;                 ///< not to be relied on any more
  std::shared_ptr<Client> owner;        ///< when nobody else has the client

  Watch(Client& c, librados::IoCtx io, const string& oid, bufferlist answer, How how)
    : c(c), io(io), oid(oid), answer(std::move(answer)), how(how) {}

  void handle_notify(uint64_t id, uint64_t cookie, uint64_t, bufferlist& bl) override {
    std::lock_guard l(m);
    seen.insert(bl.to_str());
    if (how == answers) {
      ack(id, cookie);
    } else if (how == late) {
      waiting.push_back({id, cookie});
    }
  }
  void handle_error(uint64_t cookie, int err) override {
    std::lock_guard l(m);
    error = err;
  }
  void ack_waiting() {
    std::lock_guard l(m);
    for (auto [id, cookie] : waiting) {
      ack(id, cookie);
    }
    waiting.clear();
  }
  bool saw(const string& payload) {
    std::lock_guard l(m);
    return seen.contains(payload);
  }
  int failed() {
    std::lock_guard l(m);
    return error;
  }
private:
  std::mutex m;                         ///< the callbacks come from another thread
  std::set<string> seen;
  vector<std::pair<uint64_t, uint64_t>> waiting;
  int error = 0;

  void ack(uint64_t id, uint64_t cookie) {
    bufferlist bl = answer;
    io.notify_ack(oid, id, cookie, bl);
  }
};
using WatchRef = std::shared_ptr<Watch>;

struct Watched {
  Actor& a;
  const Pool& pool;
  ObjectRef o;
  vector<WatchRef> watches;
  int replaced = 0;             ///< how often the object was deleted, or is about to be
  int notified = 0;
  int adding = 0, added = 0;    ///< watches that are being made, or were started
  bool lost = false;            ///< there is a watcher that is not in watches and does not answer

  Watched(Actor& a, const Pool& pool, ObjectRef o) : a(a), pool(pool), o(o) {
    o->world.watched = true;
  }
  librados::IoCtx ioctx(Client& c) { return c.ioctx(pool, o->nspace, o->locator); }

  /// While the PG is not active nothing happens to its watches either: this may
  /// take as long as a request
  bool overdue(ceph::mono_time since) const {
    const auto limit = a.r.options.stuck_limit;
    return limit > 0s && ceph::mono_clock::now() - since > limit;
  }

  /// Has the watch been alive all the time? A reply to a ping that was sent
  /// from now on proves it: the OSD forgets a watch only once
  Awaitable<bool> confirmed(WatchRef w) {
    const auto start = ceph::mono_clock::now();
    while (!overdue(start)) {
      const int age = w->leaving || w->failed() ? -ENOTCONN : w->io.watch_check(w->handle);
      if (age < 0) {
        co_return false;
      }
      if (std::chrono::milliseconds(age) < ceph::mono_clock::now() - start) {
        co_return true;
      }
      co_await a.r.sleep(200ms);
    }
    a.r.failure(fmt::format("the watch of {} on {} got no reply to pings for {} s", w->c.name,
                            o->name, a.r.options.stuck_limit.count()));
    co_return false;
  }
};

Awaitable<> add_watch(Watched& x, Client& c, double odd = 0.2)
{
  Actor& a = x.a;
  const auto how = !a.chance(odd) ? Watch::answers : a.chance(0.8) ? Watch::late : Watch::silent;
  auto w = std::make_shared<Watch>(c, x.ioctx(c), x.o->name,
                                   a.bl("answer" + a.text(a.rand(0, 40))), how);
  a.keep(w);
  const int replaced = x.replaced;
  const uint32_t timeout = a.pick({0, 0, 10, 60});
  if (timeout) {
    w->timeout = std::chrono::seconds(timeout);
  }
  ++x.adding;
  ++x.added;
  int r = co_await a.r.blocking([&] {
    return w->io.watch3(x.o->name, &w->handle, w.get(), timeout);
  });
  --x.adding;
  a.r.covered("watch", r);
  if (r == 0) {
    x.watches.push_back(w);
  } else if (replaced == x.replaced && r != -ENOTCONN) {
    a.r.failure("watch on " + x.o->name + " returned " + cpp_strerror(r));
  }
}

Awaitable<> end_watch(Watched& x, WatchRef w)
{
  Actor& a = x.a;
  std::erase(x.watches, w);
  w->leaving = true;
  const int replaced = x.replaced;
  // A handle is an address: a new watch may get that of one that ended
  const bool alone = !x.adding;
  const int added = x.added;
  int r = co_await a.r.blocking([&] { return w->io.unwatch2(w->handle); });
  a.r.covered("unwatch", r);
  if (r < 0 && r != -ENOTCONN && replaced == x.replaced && !w->failed()) {
    a.r.failure("unwatch on " + x.o->name + " returned " + cpp_strerror(r));
  }
  if (r == 0) {
    std::list<obj_watch_t> all;
    auto io = x.ioctx(a.client());
    r = co_await a.r.blocking([&] { return io.list_watchers(x.o->name, &all); });
    a.r.covered("list-watchers", r);
    for (auto& i : all) {
      if (alone && added == x.added &&
          uint64_t(i.watcher_id) == w->c.rados.get_instance_id() && i.cookie == w->handle) {
        a.r.failure("a watcher of " + x.o->name + " is still listed after unwatch");
      }
    }
  }
}

Awaitable<> notify(Watched& x, Client& c)
{
  Actor& a = x.a;
  const vector<WatchRef> before = x.watches;
  const bool silent = x.lost ||
    std::ranges::any_of(before, [] (auto& w) { return w->how == Watch::silent; });
  const string payload = "notify" + std::to_string(++x.notified) + a.text(a.pick({0, 10, 1000}));
  const uint64_t timeout = silent ? a.pick({1000, 3000}) : a.pick({5000, 30000});
  bufferlist out;
  auto io = x.ioctx(c);
  const int replaced = x.replaced;
  const uint64_t checked = x.o->checked;
  const auto start = ceph::mono_clock::now();
  int r = co_await a.r.blocking([&] {
    bufferlist bl;
    bl.append(payload);
    return io.notify2(x.o->name, bl, timeout, &out);
  });
  a.r.covered("notify", r);
  const std::chrono::duration<double> took = ceph::mono_clock::now() - start;
  if (took > std::chrono::milliseconds(timeout) + 10s) {
    // If other requests were answered, the PG was active for at least some of the time
    a.r.log() << fmt::format("WARNING: slow notify on {}: {:.1f} s with a timeout of {} ms, "
                             "returned {}; meanwhile {} bursts of other requests were answered",
                             x.o->name, took.count(), timeout, r, x.o->checked - checked)
              << std::endl;
  }
  if (replaced != x.replaced) {
    co_return;                  // while the watchers were thrown out
  }
  if (r != 0 && r != -ETIMEDOUT) {
    a.r.failure("notify on " + x.o->name + " returned " + cpp_strerror(r));
    co_return;
  }
  if (!out.length()) {
    if (r == 0) {
      a.r.failure("notify on " + x.o->name + " returned 0 but no list of watchers");
    }
    co_return;
  }
  vector<librados::notify_ack_t> acks;
  vector<librados::notify_timeout_t> timeouts;
  io.decode_notify_response(out, &acks, &timeouts);
  for (auto& w : before) {
    if (w->leaving) {
      continue;                 // and the next may have the same handle
    }
    const uint64_t id = w->c.rados.get_instance_id();
    auto of = [&] (auto& i) { return i.notifier_id == id && i.cookie == w->handle; };
    auto ack = std::ranges::find_if(acks, of);
    if (ack != acks.end()) {
      a.r.covered("notify-ack", 0);
      if (!ack->payload_bl.contents_equal(w->answer)) {
        a.r.failure("notify on " + x.o->name + " returned '" + ack->payload_bl.to_str() +
                    "' for the watcher that answered '" + bufferlist(w->answer).to_str() + "'");
      }
      if (w->how == Watch::silent || !w->saw(payload)) {
        a.r.failure("notify on " + x.o->name +
                    " lists an answer of a watcher that did not give one");
      }
    } else if ((r == 0 || std::ranges::none_of(timeouts, of)) && co_await x.confirmed(w) &&
               replaced == x.replaced) {
      a.r.failure("notify on " + x.o->name + " returned " + cpp_strerror(r) +
                  " and did not mention a watcher that was there all the time");
    }
  }
}

Awaitable<> list_watchers(Watched& x, Client& c)
{
  Actor& a = x.a;
  const vector<WatchRef> before = x.watches;
  const int replaced = x.replaced;
  std::list<obj_watch_t> all;
  auto io = x.ioctx(c);
  int r = co_await a.r.blocking([&] { return io.list_watchers(x.o->name, &all); });
  a.r.covered("list-watchers", r);
  if (r < 0) {
    a.r.failure("list_watchers on " + x.o->name + " returned " + cpp_strerror(r));
  }
  for (auto& w : before) {
    const bool found = std::ranges::any_of(all, [&] (auto& i) {
      return uint64_t(i.watcher_id) == w->c.rados.get_instance_id() && i.cookie == w->handle;
    });
    if (!found && co_await x.confirmed(w) && replaced == x.replaced) {
      a.r.failure("list_watchers on " + x.o->name + " left one out");
    }
  }
}

/// They must hear of it when the object they watched is no more
Awaitable<> thrown_out(Watched& x, vector<WatchRef> before)
{
  Actor& a = x.a;
  const auto start = ceph::mono_clock::now();
  for (auto& w : before) {
    while (!w->failed() && w->io.watch_check(w->handle) >= 0) {
      if (x.overdue(start)) {
        a.r.failure(fmt::format("a watcher of {} heard nothing of the object's removal for {} s",
                                x.o->name, a.r.options.stuck_limit.count()));
        break;
      }
      co_await a.r.sleep(50ms);
    }
    co_await end_watch(x, w);
    if (a.chance(0.8)) {
      co_await add_watch(x, w->c);
    }
  }
}

/*
 * sysobj, RGW bucket logging: the object is replaced while it is watched. With a version, only if
 * nobody else did that since it was read. Otherwise it was not deleted, and all still watch it.
 */
Awaitable<> replace_watched(Watched& x, Client& c)
{
  Actor& a = x.a;
  const vector<WatchRef> before = x.watches;
  vector<WatchRef> alive;
  const bool guarded = a.chance(0.6);
  obj_version version;
  const auto proven = ceph::mono_clock::now();
  if (guarded) {
    for (auto& w : before) {
      if (co_await x.confirmed(w)) {
        alive.push_back(w);
      }
    }
    ROp r;
    cls_version_read(r, nullptr);
    auto reply = co_await a.r.read(c, x.o, "objv-read", std::move(r));
    if (auto v = reply.get<cls_version_read_ret>(0)) {
      version = v->objv;
    }
    if (a.chance(0.6)) {
      ++version.ver;            // so somebody was faster
    }
  }
  for (auto& w : before) {
    w->leaving = true;
  }
  ++x.replaced;
  WOp op;
  op.remove();
  op.set_op_flags2(librados::OP_FAILOK);
  op.create(false);
  if (guarded) {
    cls_version_check(op, version, VER_COND_EQ);
    obj_version next(version.ver + 1, a.text(24));
    cls_version_set(op, next);
  }
  op.write_full(a.data_of(a.rand(1, 3000)));
  if (guarded) {
    op.setxattr("user.rgw.acl", a.bl(a.text(50)));
  }
  auto reply = co_await a.r.write(c, x.o, guarded ? "replace-objv" : "replace", std::move(op));
  ++x.replaced;
  if (reply) {
    co_await thrown_out(x, before);
    co_return;
  }
  for (auto& w : before) {
    w->leaving = false;
  }
  for (auto& w : alive) {
    // It cannot have timed out yet
    if (!co_await x.confirmed(w) && ceph::mono_clock::now() - proven < w->timeout) {
      a.r.failure("a watcher of " + x.o->name + " was thrown out by a request that failed");
    }
  }
  co_await list_watchers(x, c);
}

/// A client that was cut off, and is not blocklisted: the OSD forgets its watch after a time
Awaitable<> lost_watcher(Watched& x)
{
  Actor& a = x.a;
  std::shared_ptr<Client> c = co_await a.r.extra_client();
  if (!c) {
    co_return;
  }
  c->rados.conf_set("objecter_inject_no_watch_ping", "true");
  auto w = std::make_shared<Watch>(*c, x.ioctx(*c), x.o->name, bufferlist(), Watch::silent);
  w->owner = c;
  a.keep(w);
  const std::chrono::seconds timeout(a.pick({5, 10}));
  const int replaced = x.replaced;
  const auto start = ceph::mono_clock::now();
  x.lost = true;
  int r = co_await a.r.blocking([&] {
    return w->io.watch3(x.o->name, &w->handle, w.get(), timeout.count());
  });
  a.r.covered("watch", r);
  auto io = x.ioctx(a.client());
  auto quick = start;           // from then on the PG answered without delay
  while (r == 0 && !a.r.stopping()) {
    co_await a.r.sleep(500ms);
    const auto asked = ceph::mono_clock::now();
    if (asked - start > timeout) {
      // The watch stays while the object has to be recovered. A write makes that urgent
      WOp op;
      op.setxattr("ver", a.bl(a.text(10)));
      co_await a.r.write(a.client(), x.o, "setxattrs", std::move(op));
    }
    std::list<obj_watch_t> all;
    r = co_await a.r.blocking([&] { return io.list_watchers(x.o->name, &all); });
    a.r.covered("list-watchers", r);
    const auto now = ceph::mono_clock::now();
    const auto age = now - start;
    if (std::ranges::none_of(all, [&] (auto& i) {
          return uint64_t(i.watcher_id) == c->rados.get_instance_id(); })) {
      if (r == 0 && replaced == x.replaced) {
        a.r.covered("watch-timeout", 0);
        if (age < timeout) {
          const auto ms = std::chrono::duration_cast<std::chrono::milliseconds>(age);
          a.r.failure(fmt::format("a watcher of {} was dropped {} ms after it was added, not {} s",
                                  x.o->name, ms.count(), timeout.count()));
        }
      }
      break;
    }
    if (now - asked > 2s) {
      quick = now;              // a new primary gives it the whole time again
    } else if (now - quick > timeout + 180s) {
      a.r.failure(fmt::format("a watcher of {} with a timeout of {} s that is silent for {} s is "
                              "still there", x.o->name, timeout.count(),
                              std::chrono::duration_cast<std::chrono::seconds>(age).count()));
      break;
    }
  }
  x.lost = false;
  co_await a.r.blocking([&] { w->io.unwatch2(w->handle); return c->rados.watch_flush(); });
}

Awaitable<> watchers(Actor& a)
{
  const Pool& pool = a.chance(0.5) ? a.data : a.meta;
  Watched x(a, pool, somewhere(a, pool, "header"));
  WOp create;
  create.create(false);
  if (!co_await a.r.write(a.client(), x.o, "create-any", std::move(create))) {
    co_return;
  }
  int busy = 0;                 // ops for which the object must stay as it is
  Step step = [&] (Client& c) -> Awaitable<> {
    for (auto& w : x.watches) {
      w->ack_waiting();
    }
    switch (a.rand(0, 19)) {
    case 0: case 1:
      if (x.watches.size() < 8) {
        co_await add_watch(x, c);
      }
      break;
    case 2:
      if (!x.watches.empty() && !busy) {
        co_await end_watch(x, a.pick(x.watches));
      }
      break;
    case 3: case 4: case 5: case 6: case 7: case 8:
      co_await notify(x, c);
      break;
    case 9:
      co_await list_watchers(x, c);
      break;
    case 10:
      if (!busy) {
        ++busy;
        co_await replace_watched(x, c);
        --busy;
      }
      break;
    case 11: {
      // the watchers read what changed
      ROp r;
      r.read(0, 0, nullptr, nullptr);
      co_await a.r.read(c, x.o, "read-whole", std::move(r));
      break;
    }
    case 12:
      co_await a.r.sleep(std::chrono::milliseconds(a.pick({10, 100, 2000})));
      break;
    default: {
      WOp op;
      if (a.chance(0.5)) {
        op.write_full(a.data_of(a.rand(0, 5000)));
      } else {
        op.setxattr("ver", a.bl(a.text(10)));
      }
      const bool full = op.raw().ops[0].op.op == CEPH_OSD_OP_WRITEFULL;
      const char* shape = full ? "writefull" : "setxattrs";
      co_await a.r.write(c, x.o, shape, std::move(op));
      break;
    }
    }
  };
  // Late answers must come also when all are busy
  bool done = false;
  Group g(a.r);
  auto answer = [&] () -> Awaitable<> {
    while (!done) {
      for (auto& w : x.watches) {
        w->ack_waiting();
      }
      co_await a.r.sleep(50ms);
    }
  };
  g.start(answer());
  if (a.chance(0.3)) {
    g.start(lost_watcher(x));
  }
  co_await crowd(a, a.rand(2, 6), a.rand(20, 100), step);
  while (!x.watches.empty()) {
    co_await end_watch(x, x.watches.back());
  }
  done = true;
  co_await g.wait();
  // No callback may come once the watches are gone
  co_await a.r.blocking([&] {
    for (int i = 0; i < a.r.num_clients(); ++i) {
      a.r.client(i).rados.watch_flush();
    }
    return 0;
  });
  co_await a.r.retire(x.o);
}

/*
 * librbd/managed_lock and the MDS: a client is dead, or seems to be. Another one takes its lock:
 * it is blocklisted first, and from then on none of its writes may land.
 */
Awaitable<> takeover(Actor& a)
{
  Watched header(a, a.meta, a.meta_object("rbd_header"));
  vector<ObjectRef> objects;
  for (int i = 0; i < 4; ++i) {
    objects.push_back(a.object("data." + std::to_string(i)));
  }
  WOp create;
  create.create(false);
  co_await a.r.write(a.client(), header.o, "create-any", std::move(create));

  auto lock = [&] (Client& c, const string& cookie) -> Awaitable<Reply> {
    WOp op;
    rados::cls::lock::lock(&op, "rbd_lock", ClsLockType::EXCLUSIVE, cookie, "internal", "",
                           utime_t(), 0);
    co_return co_await a.r.write(c, header.o, "lock", std::move(op));
  };
  auto change = [&] (Client& c, const string& cookie) -> Awaitable<> {
    // With a guard on the header, and without one on the data
    WOp op;
    if (a.chance(0.3)) {
      rados::cls::lock::assert_locked(&op, "rbd_lock", ClsLockType::EXCLUSIVE, cookie, "internal");
      op.setxattr("epoch", a.bl(a.text(8)));
      co_await a.r.write(c, header.o, "lock-guard-setxattr", std::move(op));
    } else if (a.data.overwrites) {
      op.write(a.rand(0, 15) * 4096, a.data_of(a.rand(1, 5) * 4096));
      co_await a.r.write(c, a.pick(objects), "write-range", std::move(op));
    } else {
      op.write_full(a.data_of(a.rand(1, 40000)));
      co_await a.r.write(c, a.pick(objects), "writefull", std::move(op));
    }
  };
  for (int round = 0; round < 2 && !a.r.stopping(); ++round) {
    std::shared_ptr<Client> victim = co_await a.r.extra_client();
    if (!victim) {
      co_return;
    }
    a.keep(victim);
    const string cookie = "auto " + a.text(8);
    co_await lock(*victim, cookie);
    co_await add_watch(header, *victim, 0);
    if (!header.watches.empty()) {
      header.watches.back()->owner = victim;
    }
    // It writes on and on
    bool stop = false;
    Group g(a.r);
    auto writer = [&] () -> Awaitable<> {
      while (!stop) {
        co_await change(*victim, cookie);
      }
    };
    for (int i = a.rand(1, 6); i > 0; --i) {
      g.start(writer());
    }
    co_await a.r.sleep(std::chrono::milliseconds(a.rand(1, 1000)));

    Client& next = a.client();
    const string mine = "auto " + a.text(8);
    while (!a.r.stopping()) {
      auto got = co_await lock(next, mine);
      if (got.rc != -EBUSY) {
        break;
      }
      ROp info;
      rados::cls::lock::get_lock_info_start(&info, "rbd_lock");
      auto reply = co_await a.r.read(next, header.o, "cls-xattr-read", std::move(info));
      auto holders = reply.get<cls_lock_get_info_reply>(0);
      if (!holders || holders->lockers.empty()) {
        continue;
      }
      auto& id = holders->lockers.begin()->first;
      if (id.locker == victim->inst.name) {
        co_await list_watchers(header, next);
        for (auto& w : header.watches) {
          w->leaving = true;
        }
        co_await a.r.blocklist(*victim);
      }
      WOp op;
      rados::cls::lock::break_lock(&op, "rbd_lock", id.cookie, id.locker);
      co_await a.r.write(next, header.o, "lock", std::move(op));
    }
    if (!victim->blocklisted) {
      for (auto& w : header.watches) {
        w->leaving = true;
      }
      co_await a.r.blocklist(*victim);
    }
    // Read all, and go on from there
    for (int i = 0; i < 30; ++i) {
      if (i < int(objects.size())) {
        ROp r;
        r.read(0, 0, nullptr, nullptr);
        co_await a.r.read(next, objects[i], "read-whole", std::move(r));
      }
      co_await change(next, mine);
    }
    stop = true;
    co_await g.wait();
    WOp give;
    rados::cls::lock::unlock(&give, "rbd_lock", mine);
    co_await a.r.write(next, header.o, "lock", std::move(give));
    for (auto& w : header.watches) {
      a.keep(w);
      co_await a.r.blocking([&] { w->io.unwatch2(w->handle); return w->c.rados.watch_flush(); });
    }
    header.watches.clear();
  }
  co_await a.r.retire(header.o);
  co_await retire_all(a, objects);
}

/*
 * A pool over its quota. The client holds back what may write, unless a flag says that it wants
 * an error (RGW) or that the pool being full does not matter (the MDS). All that use the pool
 * would wait, so it gets one of its own. That moves PGs around: it runs only when asked for.
 */
struct FullPool {
  Actor& a;
  const Pool& pool;
  const string name = pool.name;
  vector<ObjectRef> objects, waiting;

  FullPool(Actor& a, const Pool& pool) : a(a), pool(pool) {
    for (int i = 0; i < 12; ++i) {
      (i < 8 ? objects : waiting).push_back(a.r.object(pool, a.id + "full" + std::to_string(i)));
    }
  }
  static Awaitable<int> mon(Actor& a, string command, string *out = nullptr) {
    bufferlist bl;
    string status;
    Client& c = a.client();
    int r = co_await a.r.blocking([&] {
      return c.rados.mon_command(string(command), {}, &bl, &status);
    });
    if (r < 0) {
      a.r.log() << command << ": " << status << std::endl;
    }
    if (out) {
      *out = bl.to_str();
    }
    co_return r;
  }
  Awaitable<> set_quota(const string& field, uint64_t value) {
    co_await mon(a, fmt::format(
      R"({{"prefix": "osd pool set-quota", "pool": "{}", "field": "{}", "val": "{}"}})",
      name, field, value));
  }
  /// The monitor finds out some seconds later. Then all clients must know, too
  Awaitable<bool> becomes(bool full) {
    const auto start = ceph::mono_clock::now();
    while (ceph::mono_clock::now() - start < 180s) {
      string pools;
      co_await mon(a, R"({"prefix": "osd pool ls", "detail": "detail"})", &pools);
      const auto line = pools.find("'" + name + "'");
      const auto end = pools.find('\n', line);
      if (line != string::npos &&
          full == (pools.substr(line, end - line).find("full_quota") != string::npos)) {
        co_await a.r.blocking([&] {
          int r = 0;
          for (int i = 0; i < a.r.num_clients() && r == 0; ++i) {
            r = a.r.client(i).rados.wait_for_latest_osdmap();
          }
          return r;
        });
        co_return true;
      }
      co_await a.r.sleep(1s);
    }
    a.r.failure("pool " + name + (full ? " does not become full" : " stays full"));
    co_return false;
  }
  Awaitable<> fill(Client& c, ObjectRef o) {
    WOp op;
    op.write_full(a.data_of(65536));
    op.setxattr("version", a.bl("1"));
    if (pool.supports_omap) {
      op.omap_set({{"key", a.bl(a.text(20))}});
    }
    co_await a.r.write(c, o, "writefull", std::move(op));
  }
  Awaitable<> step(Client& c);
  Awaitable<> held_back(Client& c, ObjectRef o);
};

Awaitable<> FullPool::step(Client& c)
{
  auto o = a.pick(objects);
  SendOptions so;
  so.flags = a.chance(0.7) ? librados::OPERATION_FULL_TRY : librados::OPERATION_FULL_FORCE;
  const uint64_t size = o->world.head.size;
  WOp op;
  const char *shape = "write-range";
  switch (a.rand(0, 9)) {
  case 0: op.write(size, a.data_of(a.rand(1, 65536))); break;
  case 1: op.write(0, a.data_of(std::max<uint64_t>(size / 2, 1))); break;       // does not grow
  case 2: op.write_full(a.data_of(size + a.rand(1, 65536))); shape = "writefull"; break;
  case 3: op.write_full(a.data_of(std::max<uint64_t>(size, 1))); shape = "writefull"; break;
  case 4:
    // The write is refused only at the end: nothing of it may be left
    op.setxattr("version", a.bl(a.text(5)));
    op.write(size, a.data_of(4096));
    op.cmpxattr("version", LIBRADOS_CMPXATTR_OP_NE, a.bl("none"));
    shape = "guard-late-setxattr-write";
    break;
  case 5:
    if (!pool.supports_omap) {
      co_return;
    }
    op.omap_set({{"key" + std::to_string(a.rand(0, 9)), a.bl(a.text(200))}});
    shape = "omap-set";
    break;
  case 6:
    op.remove();
    shape = "delete-full";
    break;
  default: {
    ROp r;
    r.read(0, 0, nullptr, nullptr);
    const int ordered = librados::OPERATION_ORDER_READS_WRITES;
    so.flags = a.chance(0.4) ? 0 : so.flags | ordered;
    co_await a.r.read(c, o, so.flags ? "read-rwordered" : "read-whole", std::move(r), so);
    co_return;
  }
  }
  auto reply = co_await a.r.write(c, o, shape, std::move(op), so);
  a.r.covered("full-pool", reply.rc);
  if (so.flags == librados::OPERATION_FULL_FORCE && (reply.rc == -EDQUOT || reply.rc == -ENOSPC)) {
    a.r.failure(string(shape) + " with FULL_FORCE was refused as the pool is full");
  }
}

/// These wait in the client until there is space, in their order
Awaitable<> FullPool::held_back(Client& c, ObjectRef o)
{
  Pipeline p(a.r);
  for (int i = a.rand(2, 5); i > 0; --i) {
    WOp op;
    switch (a.rand(0, 3)) {
    case 0:
      op.remove();
      p.add(a.r.write(c, o, "delete", std::move(op)));
      break;
    case 1:
      op.write_full(a.data_of(a.rand(1, 100000)));
      p.add(a.r.write(c, o, "writefull", std::move(op)));
      break;
    default:
      op.write(a.rand(0, 20) * 4096, a.data_of(a.rand(1, 20000)));
      p.add(a.r.write(c, o, "write-range", std::move(op)));
      break;
    }
    if (a.chance(0.4)) {
      ROp r;
      r.read(0, 0, nullptr, nullptr);
      p.add(a.r.read(c, o, "read-rwordered", std::move(r),
                     SendOptions{.flags = librados::OPERATION_ORDER_READS_WRITES}));
    }
  }
  co_await p.wait();
}

Awaitable<> full_pool(Actor& a)
{
  static int running = 0;
  if (running) {
    co_await a.r.sleep(1s);
    co_return;
  }
  ++running;
  auto pool = std::make_shared<Pool>();
  a.keep(pool);
  const string name = a.r.options.prefix + a.id + "pool";
  string profile;
  string create = fmt::format(R"("prefix": "osd pool create", "pool": "{}", "pg_num": 8)", name);
  if (a.data.erasure) {
    co_await FullPool::mon(a, fmt::format(
      R"({{"prefix": "osd pool get", "pool": "{}", "var": "erasure_code_profile"}})", a.data.name),
      &profile);
    const auto start = profile.find(": ");
    profile = start == string::npos ? "default"
      : profile.substr(start + 2, profile.find('\n') - start - 2);
    create += fmt::format(R"(, "pool_type": "erasure", "erasure_code_profile": "{}")", profile);
  }
  int r = co_await FullPool::mon(a, "{" + create + "}");
  if (r == 0 && a.data.erasure) {
    for (auto [var, on] : {std::pair("allow_ec_overwrites", a.data.overwrites),
                           std::pair("allow_ec_optimizations", a.data.ec_optimizations)}) {
      if (on) {
        co_await FullPool::mon(a, fmt::format(
          R"({{"prefix": "osd pool set", "pool": "{}", "var": "{}", "val": "true"}})", name, var));
      }
    }
  }
  if (r == 0) {
    OsdLimits limits;
    r = co_await a.r.blocking([&] {
      for (int i = 0; i < a.r.num_clients(); ++i) {
        a.r.client(i).rados.wait_for_latest_osdmap();
      }
      return describe_pool(a.r.client(0).rados, name, pool.get(), &limits);
    });
  }
  if (r < 0) {
    a.r.failure("cannot create a pool: " + cpp_strerror(r));
    --running;
    co_return;
  }
  {
    FullPool x(a, *pool);
    co_await FullPool::mon(a, fmt::format(
      R"({{"prefix": "osd pool application enable", "pool": "{}", "app": "rados"}})", name));
    for (auto& o : x.objects) {
      co_await x.fill(a.client(), o);
    }
    co_await x.fill(a.client(), x.waiting[0]);
    Watched w(a, *pool, a.r.object(*pool, a.id + "watched"));
    co_await x.fill(a.client(), w.o);
    // A client that sends its writes twice does so with the pings of a watch,
    // and holds back the second one
    co_await add_watch(w, a.r.client(0), 0);
    for (int round = 0; round < 2 && !a.r.stopping(); ++round) {
      const string field = a.pick({"max_objects", "max_bytes"});
      co_await x.set_quota(field, field == "max_objects" ? 2 : 65536);
      if (!co_await x.becomes(true)) {
        co_await x.set_quota(field, 0);
        co_await x.becomes(false);
        break;
      }
      Group held(a.r);
      for (auto& o : x.waiting) {
        held.start(x.held_back(a.client(), o));
      }
      Step step = [&] (Client& c) -> Awaitable<> {
        if (a.chance(0.05)) {
          co_await notify(w, c);
        } else {
          co_await x.step(c);
        }
      };
      co_await crowd(a, a.rand(2, 6), a.rand(50, 200), step);
      for (auto& i : w.watches) {
        if (!co_await w.confirmed(i)) {
          a.r.failure("a watch was lost while its pool was full");
        }
      }
      co_await x.set_quota(field, 0);
      co_await x.becomes(false);
      co_await held.wait();
    }
    for (auto& i : w.watches) {
      a.keep(i);
      co_await a.r.blocking([&] { i->io.unwatch2(i->handle); return i->c.rados.watch_flush(); });
    }
    co_await retire_all(a, x.objects);
    co_await retire_all(a, x.waiting);
    co_await a.r.retire(w.o);
  }
  co_await FullPool::mon(a, fmt::format(
    R"({{"prefix": "osd pool delete", "pool": "{0}", "pool2": "{0}", )"
    R"("yes_i_really_really_mean_it": true}})", name));
  --running;
}

} // anonymous namespace

void add_watch_actors(vector<ActorType>& types)
{
  types.push_back({"watch", 5, ActorType::nothing, watchers});
  types.push_back({"takeover", 1, ActorType::nothing, takeover});
  types.push_back({"full-pool", 0, ActorType::overwrites, full_pool});
}

} // namespace client_ops
