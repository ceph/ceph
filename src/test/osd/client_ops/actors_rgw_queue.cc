// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:nil -*-
// vim: ts=8 sw=2 sts=2 expandtab

/*
 * ceph_test_rados_client_ops: RGW's queues. A two phase commit queue holds the notifications
 * of a topic, a FIFO spreads the entries of a log over several objects.
 */

#include "cls/2pc_queue/cls_2pc_queue_client.h"
#include "cls/2pc_queue/cls_2pc_queue_ops.h"
#include "cls/fifo/cls_fifo_ops.h"
#include "cls/fifo/cls_fifo_types.h"
#include "cls/lock/cls_lock_client.h"
#include "cls/queue/cls_queue_ops.h"

#include "Actors.h"
#include "actors_rgw.h"

namespace client_ops {

using std::string;
using std::vector;
using ceph::real_clock;
using namespace std::chrono_literals;

namespace {

/*
 * rgw_notify.cc: whoever changes an object reserves room in the queue first,
 * then commits or gives it back. One gateway at a time owns the queue: it
 * sends the entries, and removes them.
 */
Awaitable<> rgw_notifications(Actor& a)
{
  auto o = a.meta_object("topic");
  auto topics = a.meta_object("queues_list_object");
  const uint64_t size = a.pick({32768ul, 131072ul, 1ul << 20});
  int reserving = 0;            ///< requests on their way
  int holds = 0;                ///< nobody should start one
  bool dead_ones = false;       ///< a publisher died, or many did
  bool full = false;

  auto init = [&] (Client& c) -> Awaitable<> {
    WOp op;
    op.create(true);
    cls_2pc_queue_init(op, o->name, size);
    co_await rgw_write(a, c, o, "create-class-init", std::move(op));
    WOp add;
    const std::map<string, bufferlist> topic{{o->name, bufferlist()}};
    add.omap_set(topic);
    co_await rgw_write(a, c, topics, "omap-set", std::move(add));
  };
  auto until_allowed = [&] () -> Awaitable<> {
    while (holds && !a.r.stopping()) {
      co_await a.r.sleep(std::chrono::milliseconds(5));
    }
  };
  using Id = cls_2pc_reservation::id_t;
  auto reserve = [&] (Client& c, uint64_t bytes, uint32_t entries)
      -> Awaitable<std::optional<Id>> {
    co_await until_allowed();
    cls_2pc_queue_reserve_op r;
    r.size = bytes;
    r.entries = entries;
    WOp op;
    op.call("2pc_queue", "2pc_queue_reserve", r);
    ++reserving;
    auto reply = co_await rgw_write(a, c, o, "2pc-reserve", std::move(op),
                                    librados::OPERATION_RETURNVEC);
    --reserving;
    full = reply.rc == -ENOSPC;
    auto reserved = reply.get<cls_2pc_queue_reserve_ret>(0);
    if (!reserved) {
      co_return std::nullopt;   // full, or the topic is gone
    }
    co_return reserved->id;
  };
  auto commit = [&] (Client& c, vector<bufferlist> data, Id id) -> Awaitable<> {
    WOp op;
    cls_2pc_queue_commit(op, std::move(data), id);
    co_await rgw_write(a, c, o, "2pc-write", std::move(op));
  };
  auto abort = [&] (Client& c, Id id) -> Awaitable<> {
    WOp op;
    cls_2pc_queue_abort(op, id);
    co_await rgw_write(a, c, o, "2pc-write", std::move(op));
  };
  // rgw::notify::publish_reserve(), publish_commit() and publish_abort()
  auto publish = [&] (Client& c) -> Awaitable<> {
    constexpr uint64_t DEFAULT_RESERVATION = 4096;
    auto id = co_await reserve(c, DEFAULT_RESERVATION, 1);
    if (!id) {
      co_return;
    }
    if (a.chance(0.05)) {
      dead_ones = true;
      co_return;
    }
    if (a.chance(0.3)) {
      // The request itself: write the object
      co_await a.r.sleep(std::chrono::milliseconds(a.rand(1, 50)));
    }
    if (a.chance(0.15)) {
      co_await abort(c, *id);
      co_return;
    }
    vector<bufferlist> data;
    data.push_back(a.data_of(a.chance(0.1) ? a.rand(4097, 12000) : a.rand(200, 1500)));
    if (data[0].length() > DEFAULT_RESERVATION) {
      co_await abort(c, *id);
      id = co_await reserve(c, data[0].length(), 1);
      if (!id) {
        co_return;
      }
    }
    co_await commit(c, std::move(data), *id);
  };
  auto consume = [&] (Client& c) -> Awaitable<> {
    ROp known;
    known.omap_get_keys2("", 1024, nullptr, nullptr, nullptr);
    co_await a.r.read(c, topics, "omap-get-keys", std::move(known));
    rados::cls::lock::Lock lock(o->name + "_lock");
    lock.set_cookie(a.text(16));
    lock.set_duration(utime_t(a.pick({1, 60}), 0));
    lock.set_may_renew(true);
    auto take = [&] () -> Awaitable<Reply> {
      WOp op;
      op.assert_exists();
      lock.lock_exclusive(&op);
      return rgw_write(a, c, o, "lock-exists", std::move(op));
    };
    if (auto locked = co_await take(); !locked) {
      co_return;
    }
    string marker;
    for (int round = a.rand(1, 4); round > 0 && !a.r.stopping(); --round) {
      cls_queue_list_op l;
      l.max = a.pick({5, 30, 1024});
      l.start_marker = marker;
      ROp op;
      op.assert_exists();
      lock.assert_locked_exclusive(&op);
      op.call("2pc_queue", "2pc_queue_list_entries", l);
      auto reply = co_await a.r.read(c, o, "rgw-2pc-list-locked", std::move(op));
      auto listed = reply.get<cls_queue_list_ret>(2);
      if (!listed) {
        break;                  // too slow, and somebody else has the lock
      }
      if (a.chance(0.2)) {
        co_await a.r.sleep(std::chrono::milliseconds(a.pick({10, 1100})));
      }
      if (a.chance(0.2)) {
        co_await take();
      }
      // From the first that could not be delivered on, all stay
      const size_t sent = a.chance(0.8) ? listed->entries.size()
        : a.rand(0, listed->entries.size());
      if (sent) {
        WOp rm;
        rm.assert_exists();
        lock.assert_locked_exclusive(&rm);
        cls_2pc_queue_remove_entries(rm, sent == listed->entries.size() ? listed->next_marker
                                     : listed->entries[sent].marker, sent);
        auto removed = co_await rgw_write(a, c, o, "2pc-remove-locked", std::move(rm));
        if (!removed) {
          break;
        }
        if (a.chance(0.1)) {
          // Entries of an older release are put in again in the new form
          vector<bufferlist> again;
          uint64_t bytes = 0;
          for (size_t i = 0; i < sent; ++i) {
            again.push_back(listed->entries[i].data);
            bytes += again.back().length();
          }
          if (auto id = co_await reserve(c, bytes, sent)) {
            co_await commit(c, std::move(again), *id);
          }
        }
      }
      marker = listed->is_truncated && sent == listed->entries.size() ? listed->next_marker : "";
    }
    if (dead_ones && a.chance(full ? 0.8 : 0.3)) {
      // What was reserved long ago goes. Here that is before a pause. The OSD
      // compares with its own clock, so nobody reserves near that time.
      constexpr auto margin = clock_skew + std::chrono::milliseconds(50);
      ++holds;
      while (reserving && !a.r.stopping()) {
        co_await a.r.sleep(std::chrono::milliseconds(1));
      }
      co_await a.r.sleep(margin);
      const auto stale = ceph::coarse_real_clock::now();
      co_await a.r.sleep(margin);
      --holds;
      if (a.r.stopping()) {
        co_return;              // perhaps the others did not wait
      }
      co_await take();
      WOp expire;
      expire.assert_exists();
      lock.assert_locked_exclusive(&expire);
      cls_2pc_queue_expire_reservations(expire, stale);
      auto expired = co_await rgw_write(a, c, o, "2pc-remove-locked", std::move(expire));
      if (expired) {
        dead_ones = false;
      }
    }
    if (a.chance(0.9)) {
      WOp give;
      give.assert_exists();
      lock.unlock(&give);
      co_await rgw_write(a, c, o, "lock-exists", std::move(give));
    }
  };
  Step step = [&] (Client& c) -> Awaitable<> {
    switch (a.rand(0, 15)) {
    case 0: case 1: case 2:
      co_await consume(c);
      break;
    case 3: {
      // For the admin, and for a topic's statistics
      const char *method = a.pick({"2pc_queue_get_topic_stats", "2pc_queue_list_reservations",
                                   "2pc_queue_get_capacity"});
      ROp op;
      op.call("2pc_queue", method);
      co_await a.r.read(c, o, "cls-queue-read", std::move(op));
      cls_queue_list_op l;
      l.max = 100;
      ROp list;
      list.call("2pc_queue", "2pc_queue_list_entries", l);
      co_await a.r.read(c, o, "cls-queue-read", std::move(list));
      break;
    }
    case 4: {
      if (a.chance(0.1)) {
        // The topic goes while publishers have room reserved
        WOp op;
        op.remove();
        co_await rgw_write(a, c, o, "delete", std::move(op));
        WOp rm;
        const std::set<string> topic{o->name};
        rm.omap_rm_keys(topic);
        co_await rgw_write(a, c, topics, "omap-rm-keys", std::move(rm));
        co_await a.r.sleep(std::chrono::milliseconds(a.rand(0, 40)));
        co_await init(c);
      }
      break;
    }
    case 5: {
      if (a.chance(0.05)) {
        // More reservations than fit in the head: they spill to an xattr
        dead_ones = true;
        for (int batch = 0; batch < 47 && !a.r.stopping(); ++batch) {
          co_await until_allowed();
          Pipeline p(a.r);
          ++reserving;
          for (int i = 0; i < 32; ++i) {
            cls_2pc_queue_reserve_op r;
            r.size = 1;
            r.entries = 1;
            WOp op;
            op.call("2pc_queue", "2pc_queue_reserve", r);
            p.add(rgw_write(a, c, o, "2pc-reserve", std::move(op),
                            librados::OPERATION_RETURNVEC));
          }
          co_await p.wait();
          --reserving;
        }
      }
      break;
    }
    default:
      co_await publish(c);
    }
  };
  co_await init(a.client());
  co_await crowd(a, a.rand(2, 10), a.rand(50, 300), step);
  co_await a.r.retire(topics);
  co_await a.r.retire(o);
}

/*
 * neorados/cls/fifo/detail/fifo.h: entries go to the head part. When it is
 * full, a new part is written down in the journal of the meta object, made, and
 * set as the head; any client finishes what it finds in the journal.
 */
namespace fifo = rados::cls::fifo;

struct Fifo {
  Actor& a;
  ObjectRef meta;
  std::map<int64_t, ObjectRef> parts;
  vector<ObjectRef> all;
  uint64_t part_size;
  uint64_t entry_size;

  explicit Fifo(Actor& a)
    : a(a), meta(a.meta_object("fifo")), part_size(a.pick({8192ul, 32768ul, 262144ul})),
      entry_size(part_size / 4) {
    all.push_back(meta);
  }
  ObjectRef part(int64_t num) {
    auto& o = parts[num];
    if (!o) {
      o = a.meta_object("fifo." + std::to_string(num));
      all.push_back(o);
    }
    return o;
  }
  Awaitable<> create(Client& c) {
    fifo::op::create_meta m;
    m.id = meta->name;
    // When these are missing the class makes random ones, that the model cannot know
    m.oid_prefix = meta->name;
    m.version = fifo::objv{a.text(33), 1};
    m.max_part_size = part_size;
    m.max_entry_size = entry_size;
    m.exclusive = a.chance(0.2);
    WOp op;
    op.call("fifo", "create_meta", m);
    co_await a.r.write(c, meta, "fifo-meta", std::move(op));
  }
  Awaitable<std::optional<fifo::info>> read(Client& c) {
    fifo::op::get_meta g;
    ROp op;
    op.call("fifo", "get_meta", g);
    auto reply = co_await a.r.read(c, meta, "cls-queue-read", std::move(op));
    auto r = reply.get<fifo::op::get_meta_reply>(0);
    if (!r) {
      co_return std::nullopt;
    }
    co_return r->info;
  }
  /// False: somebody else changed it first
  Awaitable<bool> update(Client& c, const fifo::info& info, fifo::op::update_meta u) {
    u.version = info.version;
    WOp op;
    op.call("fifo", "update_meta", u);
    auto reply = co_await a.r.write(c, meta, "fifo-meta", std::move(op));
    co_return bool(reply);
  }
  Awaitable<> process_journal(Client& c) {
    for (int tries = 0; tries < 10 && !a.r.stopping(); ++tries) {
      auto info = co_await read(c);
      if (!info || info->journal.empty()) {
        co_return;
      }
      fifo::op::update_meta u;
      int64_t head = info->head_part_num, max = info->max_push_part_num;
      for (auto& e : info->journal) {
        auto o = part(e.part_num);
        switch (e.op) {
        case fifo::journal_entry::Op::create: {
          fifo::op::init_part i;
          i.params = info->params;
          WOp op;
          op.create(false);
          op.call("fifo", "init_part", i);
          co_await a.r.write(c, o, "create-class-init", std::move(op));
          max = std::max(max, e.part_num);
          break;
        }
        case fifo::journal_entry::Op::set_head:
          head = std::max(head, e.part_num);
          break;
        default:
          break;
        }
        u.journal_entries_rm.push_back(e);
        if (a.chance(0.02)) {
          co_return;            // died: others go on from here
        }
      }
      if (head > info->head_part_num) {
        u.head_part_num = head;
      }
      if (max > info->max_push_part_num) {
        u.max_push_part_num = max;
      }
      if (co_await update(c, *info, std::move(u))) {
        co_return;
      }
    }
  }
  /// FIFOImpl::prepare_new_head()
  Awaitable<> new_head(Client& c, const fifo::info& info) {
    const int64_t num = info.head_part_num + 1;
    using enum fifo::journal_entry::Op;
    if (info.journal.empty() && info.max_push_part_num < num) {
      fifo::op::update_meta u;
      u.journal_entries_add.emplace_back(create, num);
      u.journal_entries_add.emplace_back(set_head, num);
      co_await update(c, info, std::move(u));
    }
    co_await process_journal(c);
    // Is refused when it was set above, or by somebody else
    fifo::op::update_meta u;
    u.journal_entries_add.emplace_back(set_head, num);
    if (co_await update(c, info, std::move(u))) {
      co_await process_journal(c);
    }
  }
  /// Entries that could not be handled go to the end again
  Awaitable<> restore(Client& c) {
    rados::cls::lock::Lock lock("fifo_lock");
    lock.set_cookie(a.text(16));
    lock.set_duration(utime_t(a.pick({1, 60}), 0));
    WOp take;
    lock.lock_exclusive(&take);
    auto locked = co_await a.r.write(c, meta, "lock", std::move(take));
    if (!locked) {
      co_return;
    }
    co_await list_and_trim(c);
    co_await push(c);
    WOp give;
    lock.unlock(&give);
    co_await a.r.write(c, meta, "lock", std::move(give));
  }
  Awaitable<> push(Client& c) {
    fifo::op::push_part p;
    for (int i = a.pick({1, 1, 2, 10}); i > 0; --i) {
      p.data_bufs.push_back(a.data_of(a.rand(1, a.chance(0.1) ? entry_size : 300)));
      p.total_len += p.data_bufs.back().length();
    }
    for (int tries = 0; tries < 10 && !p.data_bufs.empty() && !a.r.stopping(); ++tries) {
      auto info = co_await read(c);
      if (!info) {
        co_await create(c);
        continue;
      }
      if (info->head_part_num < 0) {
        co_await new_head(c, *info);
        continue;
      }
      WOp op;
      op.assert_exists();
      op.call("fifo", "push_part", p);
      auto reply = co_await a.r.write(c, part(info->head_part_num), "fifo-push", std::move(op),
                                      SendOptions{.flags = librados::OPERATION_RETURNVEC});
      if (reply && reply.rvals.size() > 1 && reply.rvals[1] > 0) {
        for (int n = reply.rvals[1]; n > 0 && !p.data_bufs.empty(); --n) {
          p.total_len -= p.data_bufs.front().length();
          p.data_bufs.pop_front();
        }
      } else if (reply.rc == -ERANGE) {
        co_await new_head(c, *info);
      } else if (reply.rc != -ENOENT) {
        co_return;
      }
    }
  }
  /// A part that is full goes with its last entry: the class deletes it
  Awaitable<Reply> trim_part(Client& c, int64_t num, uint64_t ofs, bool exclusive) {
    fifo::op::trim_part t;
    t.ofs = ofs;
    t.exclusive = exclusive;
    WOp op;
    op.call("fifo", "trim_part", t);
    return a.r.write(c, part(num), "fifo-trim", std::move(op));
  }
  /// FIFOImpl::trim(): all up to and with an entry
  Awaitable<> trim(Client& c, int64_t num, uint64_t ofs, bool exclusive) {
    auto info = co_await read(c);
    if (!info || num < info->tail_part_num) {
      co_return;                // ENODATA: somebody else was here
    }
    for (int64_t n = info->tail_part_num; n < num; ++n) {
      auto reply = co_await trim_part(c, n, part_size, false);
      if (!reply && reply.rc != -ENOENT) {
        co_return;
      }
    }
    co_await trim_part(c, num, ofs, exclusive);
    if (a.chance(0.05)) {
      co_return;                // died: the tail is where a part was
    }
    for (int tries = 0; tries < 10 && info && info->tail_part_num < num; ++tries) {
      fifo::op::update_meta u;
      u.tail_part_num = num;
      if (co_await update(c, *info, std::move(u))) {
        break;
      }
      info = co_await read(c);
    }
  }
  /// FIFOImpl::list(), up to so many entries
  Awaitable<> list_and_trim(Client& c) {
    auto info = co_await read(c);
    if (!info || info->head_part_num < 0) {
      co_return;
    }
    const bool trims = a.chance(0.4);
    int left = a.pick({10, 100, 1000});
    int64_t last_num = -1;
    uint64_t last_ofs = 0;
    int64_t num = info->tail_part_num;
    uint64_t ofs = 0;
    while (left > 0 && num <= info->head_part_num && !a.r.stopping()) {
      fifo::op::list_part l;
      l.ofs = ofs;
      l.max_entries = std::min(left, a.pick({20, 100}));
      ROp op;
      op.call("fifo", "part_list", l);
      auto reply = co_await a.r.read(c, part(num), "cls-queue-read", std::move(op));
      auto r = reply.get<fifo::op::list_part_reply>(0);
      if (!r) {
        // Trimmed since. When it is still the tail, that was not written down.
        const auto tail = info->tail_part_num;
        info = co_await read(c);
        if (!info) {
          co_return;
        }
        num = info->tail_part_num > tail ? std::max(num, info->tail_part_num) : num + 1;
        ofs = 0;
        continue;
      }
      if (!r->entries.empty()) {
        last_num = num;
        last_ofs = r->entries.back().ofs;
        left -= r->entries.size();
        // from the start of the last one: it is returned again
        const bool stuck = last_ofs == ofs;
        ofs = last_ofs;
        if (r->more && !stuck) {
          continue;
        }
      }
      if (!r->full_part) {
        break;
      }
      ++num;
      ofs = 0;
    }
    if (trims && last_num >= 0) {
      co_await trim(c, last_num, last_ofs, a.chance(0.2));
    }
  }
};

Awaitable<> rgw_fifo(Actor& a)
{
  Fifo f(a);
  Step step = [&f, &a] (Client& c) -> Awaitable<> {
    switch (a.rand(0, 14)) {
    case 0: {
      // FIFO::create() by each gateway that starts
      co_await f.create(c);
      co_await f.read(c);
      break;
    }
    case 1: case 2: co_await f.list_and_trim(c); break;
    case 3: co_await f.process_journal(c); break;
    case 4: {
      auto info = co_await f.read(c);
      if (info && info->head_part_num >= 0) {
        fifo::op::get_part_info g;
        ROp op;
        op.call("fifo", "get_part_info", g);
        co_await a.r.read(c, f.part(info->head_part_num), "cls-queue-read", std::move(op));
      }
      break;
    }
    case 5:
      if (a.chance(0.3)) {
        co_await f.restore(c);
      }
      break;
    default: co_await f.push(c); break;
    }
  };
  co_await f.create(a.client());
  co_await crowd(a, a.rand(2, 8), a.rand(50, 300), step);
  if (a.chance(0.3)) {
    // The log is not needed any more
    Client& c = a.client();
    if (auto info = co_await f.read(c)) {
      for (int64_t n = info->tail_part_num; n <= info->head_part_num; ++n) {
        WOp op;
        op.remove();
        co_await a.r.write(c, f.part(n), "delete", std::move(op));
      }
      WOp op;
      op.remove();
      co_await a.r.write(c, f.meta, "delete", std::move(op));
    }
  }
  co_await retire_all(a, f.all);
}

} // anonymous namespace

void add_rgw_queue_actors(vector<ActorType>& types)
{
  const unsigned meta = ActorType::omap | ActorType::class_reads;
  types.push_back({"rgw-notifications", 5, meta, rgw_notifications});
  types.push_back({"rgw-fifo", 5, meta, rgw_fifo});
}

} // namespace client_ops
