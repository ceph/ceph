// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:nil -*-
// vim: ts=8 sw=2 sts=2 expandtab

#include "Runner.h"

#include <algorithm>
#include <iomanip>
#include <iostream>
#include <thread>

#include <boost/asio/post.hpp>
#include <fmt/ostream.h>

#include "common/errno.h"
#include "librados/AioCompletionImpl.h"

#include "ClsHost.h"

namespace client_ops {

namespace asio = boost::asio;
using std::string;
using std::vector;
using namespace std::chrono_literals;

Runner::Runner(const Options& options, Pool data, Pool meta)
  : options(options), data(std::move(data)), meta(std::move(meta)),
    rng(options.seed), full_pools(std::min(this->data.epoch, this->meta.epoch))
{
}

int Runner::connect()
{
  // A test of one kind of client is worth less than one of several
  using Conf = vector<std::pair<string, string>>;
  static const struct {
    const char *name;
    Conf conf;
    int read_flags;
    const char *reads_from;
  } kinds[] = {
    {"plain", {}, 0, "the primary"},
    {"resends writes", {{"objecter_retry_writes_after_first_reply", "true"}}, 0, "the primary"},
    {"balances reads", {}, librados::OPERATION_BALANCE_READS, "any replica"},
    {"localizes reads", {}, librados::OPERATION_LOCALIZE_READS, "the nearest replica"},
  };
  for (int i = 0; i < std::max(options.clients, 2); ++i) {
    auto& kind = kinds[i % std::size(kinds)];
    auto c = std::make_unique<Client>(next_client++, kind.name);
    c->read_flags = kind.read_flags;
    int r = c->connect(kind.conf);
    if (r < 0) {
      std::cerr << "cannot connect: " << cpp_strerror(r) << std::endl;
      return r;
    }
    std::cout << "client " << c->index << " (" << c->name << ") is " << c->inst
              << ", reads from " << kind.reads_from << std::endl;
    clients.push_back(std::move(c));
  }
  return 0;
}

Awaitable<std::unique_ptr<Client>> Runner::extra_client()
{
  auto c = std::make_unique<Client>(next_client++, "to be blocklisted");
  int r = co_await blocking([&] { return c->connect({}); });
  if (r < 0) {
    failure("cannot connect one more client: " + cpp_strerror(r));
    c.reset();
  }
  co_return c;
}

ObjectRef Runner::object(const Pool& pool, const string& name,
                         const string& nspace, const string& locator)
{
  return std::make_shared<Object>(ctx, pool, options.prefix + name, nspace, locator);
}

bool Runner::stopping() const
{
  return failures >= options.max_failures || stuck ||
    ceph::mono_clock::now() - started > options.runtime ||
    (options.max_ops && ops_done >= options.max_ops);
}

std::ostream& Runner::log()
{
  return std::cout << ceph_clock_now() << " ";
}

void Runner::failure(const string& what)
{
  if (!failures++) {
    first_failure = what.substr(0, what.find("\n\n"));
  }
  log() << "FAILED: " << what << std::endl;
}

void Runner::failure(const string& activity, const std::exception_ptr& e, const string& ids)
{
  string what = activity;
  try {
    if (e) {
      std::rethrow_exception(e);
    }
  } catch (const std::exception& e) {
    what += string(": ") + e.what();
  } catch (...) {
    what += ": unknown exception";
  }
  what += "\n  the last reply before that was to " + last_reply;
  // Those of a burst that is not over were not checked: one may be the reason
  int lines = 0;
  for (auto o : busy) {
    for (auto& r : o->burst) {
      if (r.end && !ids.empty() && o->name.starts_with(options.prefix + ids) && ++lines <= 50) {
        what += (lines == 1 ? "\n  not checked yet:\n    " : "\n    ") + o->name + ": " +
          fmt::format("{}", fmt::streamed(r));
      }
    }
  }
  failure(what);
  if (left_parts) {
    give_up_all();
  }
}

void Runner::give_up_all()
{
  log() << "not waiting for " << waiting.size() << " more ops" << std::endl;
  report();
  std::cout << "FAILED" << std::endl;
  _exit(1);
}

Runner::Checks& Runner::checks_of(const Object& o)
{
  const auto name = std::string_view(o.name).substr(options.prefix.size());
  return checks[string(name.substr(0, name.find('.')))];
}

void Runner::give_up(Object& o)
{
  o.broken = true;
  given_up.insert(o.name);
  o.open_burst.clear();
  o.before_open = World();
  o.event.notify();
}

void Runner::undecided(Object& o, const Checker& checker)
{
  ++checks_of(o).undecided;
  log() << "UNDECIDED: object " << o.name << " in pool " << o.pool.name << ":\n"
        << checker.explain() << std::endl;
  give_up(o);
}

/// The replies are right if the pool was full, so go on with that
void Runner::order_undecided(Object& o, const Checker& checker)
{
  ++checks_of(o).undecided;
  o.order_undecided = true;
  log() << "UNDECIDED whether the pool was full, but if it was, this is right: "
        << checker.explain_in_order() << std::endl;
}

/// Now and then there are too many orders to try. But if that is what mostly
/// happens to an activity, its replies are not checked any more.
void Runner::check_undecided()
{
  for (auto& [name, n] : checks) {
    const uint64_t lost = n.undecided + n.skipped;
    if (n.undecided > 2 && lost * 100 > n.checked + lost) {
      failure(fmt::format("{} of {} bursts of {} could not be checked: "
                          "try a smaller --max-burst",
                          lost, n.checked + lost, name));
    }
  }
}

uint64_t Runner::begin_wait(const string& what)
{
  const uint64_t id = ++counter;
  waiting[id] = {what, ceph::mono_clock::now()};
  return id;
}

void Runner::end_wait(uint64_t id)
{
  auto w = waiting.extract(id);
  const auto t = ceph::mono_clock::now() - w.mapped().since;
  if (t > longest_wait) {
    longest_wait = t;
    longest = w.mapped();
  }
}

Awaitable<> Runner::sleep(std::chrono::milliseconds t)
{
  asio::steady_timer timer(ctx, t);
  co_await timer.async_wait(asio::use_awaitable);
}

Awaitable<int> Runner::blocking(std::function<int()> f, std::source_location where)
{
  int result = 0;
  bool done = false;
  Event event(ctx);
  const string file = where.file_name();
  const uint64_t wait = begin_wait(fmt::format(
    "the call of librados at {}:{}", file.substr(file.rfind('/') + 1), where.line()));
  auto work = asio::make_work_guard(ctx);
  std::thread t([&] {
    result = f();
    asio::post(ctx, [&] {
      done = true;
      event.notify();
    });
  });
  while (!done) {
    co_await event.wait();
  }
  t.join();
  end_wait(wait);
  co_return result;
}

// --- sending ---

namespace {

/// What must stay in place until the reply is there
struct InFlight {
  explicit InFlight(asio::io_context& ctx) : ctx(ctx), work(ctx.get_executor()), event(ctx) {}
  ~InFlight() {
    if (c) {
      c->release();
    }
  }
  asio::io_context& ctx;
  asio::executor_work_guard<asio::io_context::executor_type> work;
  std::atomic<uint64_t> *counter = nullptr;
  librados::IoCtx io;
  librados::AioCompletion *c = nullptr;
  uint64_t end = 0;
  ceph::real_time end_time;
  bool done = false;
  Event event;
};

void on_complete(rados_completion_t, void *arg)
{
  auto f = static_cast<InFlight*>(arg);
  f->end = ++*f->counter;
  f->end_time = ceph::real_clock::now();
  asio::post(f->ctx, [f] {
    f->done = true;
    f->event.notify();
  });
}

/// Take the raw output of each op, whatever the op was built with
void capture(::ObjectOperation& o, vector<bufferlist>& outs, vector<int>& rvals)
{
  const size_t n = o.ops.size();
  outs.resize(n);
  rvals.resize(n);
  for (size_t i = 0; i < n; ++i) {
    o.out_bl[i] = &outs[i];
    o.out_rval[i] = &rvals[i];
    o.out_ec[i] = nullptr;
    o.out_handler[i] = nullptr;
  }
}

const OSDOp& find_copy(const vector<OSDOp>& ops)
{
  auto op = std::ranges::find_if(ops, [] (const OSDOp& o) {
    return o.op.op == CEPH_OSD_OP_COPY_FROM || o.op.op == CEPH_OSD_OP_COPY_FROM2;
  });
  ceph_assert(op != ops.end());
  return *op;
}

/// What is wrong with a reply that no caller can use. The checker compares the
/// rest, once all ops of the burst have been answered.
string malformed(const Record& r)
{
  using ceph::decode;
  for (size_t i = 0; r.rc >= 0 && i < r.ops.size(); ++i) {
    const auto code = r.ops[i].op.op;
    auto& extent = r.ops[i].op.extent;
    auto& out = r.outs[i];
    if (code == CEPH_OSD_OP_READ && extent.length && out.length() > extent.length) {
      return fmt::format("op {}: {} bytes, for a read of {}", i, out.length(),
                         uint64_t(extent.length));
    }
    if (code != CEPH_OSD_OP_SPARSE_READ || !out.length()) {
      continue;
    }
    std::map<uint64_t, uint64_t> extents;
    bufferlist data;
    try {
      auto p = out.cbegin();
      decode(extents, p);
      decode(data, p);
    } catch (const ceph::buffer::error& e) {
      return fmt::format("op {}: cannot decode the extents: {}", i, e.what());
    }
    uint64_t end = extent.offset, total = 0;
    for (auto& [off, len] : extents) {
      if (off < end || len > data.length() ||
          (extent.length && off + len > extent.offset + extent.length)) {
        return fmt::format("op {}: the extent {}~{} is outside the read or overlaps another",
                           i, off, len);
      }
      end = off + len;
      total += len;
    }
    if (total != data.length()) {
      return fmt::format("op {}: {} bytes in the extents, but {} bytes of data", i, total,
                         data.length());
    }
  }
  return {};
}

/// A snapshot was deleted while the request for it waited: what the OSD finds
/// depends on how far the trimming got, and clients do not send one
Reply snap_is_gone(size_t ops)
{
  Reply gone;
  gone.rc = -ENOENT;
  gone.rvals.resize(ops);
  gone.outs.resize(ops);
  return gone;
}

} // anonymous namespace

Awaitable<Reply> Runner::write(Client& c, ObjectRef o, const char *shape,
                               WOp op, SendOptions options)
{
  co_return co_await send(c, std::move(o), shape, &op, nullptr,
                          std::move(options), nullptr);
}

Awaitable<Reply> Runner::read(Client& c, ObjectRef o, const char *shape,
                              ROp op, SendOptions options)
{
  co_return co_await send(c, std::move(o), shape, nullptr, &op,
                          std::move(options), nullptr);
}

Awaitable<Reply> Runner::copy(Client& c, ObjectRef o, ObjectRef source,
                              const char *shape, WOp op, SendOptions options)
{
  ceph_assert(o != source);
  while (source->exclusive || source->want_exclusive || !source->open_burst.empty()) {
    co_await source->event.wait();
  }
  const vector<OSDOp> ops(op.raw().ops.begin(), op.raw().ops.end());
  if (source->world.removed_snaps.count(uint64_t(find_copy(ops).op.copy_from.snapid))) {
    co_return snap_is_gone(ops.size());
  }
  ++source->copies;
  auto reply = co_await send(c, o, shape, &op, nullptr, std::move(options), source);
  if (!--source->copies) {
    source->past.clear();
    source->event.notify();
  }
  co_return reply;
}

/// Whether all would be well if the clocks of the hosts were further apart
static string clock_hint(const std::function<bool(std::chrono::milliseconds)>& right)
{
  for (auto skew : {1s, 2s, 5s, 10s}) {
    if (right(skew)) {
      return fmt::format("The replies are right if the clocks of the hosts differ by up to {} s: "
                         "check them.\n", skew.count());
    }
  }
  return {};
}

/// Find out which version of its source a COPY_FROM has read
bool Runner::find_source(Record& r, const Object& source)
{
  auto& op = find_copy(r.ops).op.copy_from;
  const snapid_t snap = uint64_t(op.snapid);
  const uint64_t wanted = op.src_version;
  std::shared_ptr<Obj> seen;
  bool found = false;
  std::set<uint64_t> versions;
  auto look = [&] (const World& world) {
    const Obj *s = snap == CEPH_NOSNAP ? &world.head : world.at_snap(snap);
    const bool there = s && s->visible();
    versions.insert(there ? s->user_version : 0);
    if (r.rc >= 0 ? there && s->user_version == r.version
        : r.rc == -ENOENT ? !there
        : there && (!found || (wanted && s->user_version != wanted))) {
      found = true;
      seen = there ? std::make_shared<Obj>(*s) : nullptr;
    }
  };
  if (source.past.empty()) {
    look(source.world);
  }
  for (auto& p : source.past) {
    if (p.from < r.end && p.to > r.start) {
      look(p.world);
    }
  }
  if (r.rc >= 0 && !found) {
    std::ostringstream ss;
    ss << r << "\n  copied v" << r.version << " of " << source.name
       << ", which was not that while this ran:";
    for (auto& p : source.past) {
      ss << " v" << p.world.head.user_version << " [" << p.from << "," << p.to << "]";
    }
    failure(ss.str());
    return false;
  }
  r.env.source = [seen] (const string&, snapid_t) { return seen.get(); };
  r.env.source_changed = r.rc == -ERANGE && versions.size() > 1 && seen &&
    (!wanted || seen->user_version == wanted);
  return true;
}

/// Keep what an object was during a burst for the copies of it that are in flight
void Runner::remember(Object& o, const Checker& checker, const vector<Record>& records)
{
  auto& states = checker.history();
  if (o.past.empty()) {
    o.past.push_back({states[0]});
  }
  for (size_t i = 1; i < states.size(); ++i) {
    auto& by = records[checker.makers()[i]];
    o.past.back().to = by.end;
    o.past.push_back({states[i], by.start});
  }
}

Awaitable<Exclusive> Runner::lock(ObjectRef o)
{
  auto l = co_await lock_idle(o);
  if (!o->open_burst.empty()) {
    co_await audit_locked(o);
  }
  co_return l;
}

Awaitable<Exclusive> Runner::lock_idle(ObjectRef o)
{
  ++o->want_exclusive;
  while (o->in_flight || o->exclusive) {
    co_await o->event.wait();
  }
  --o->want_exclusive;
  o->exclusive = true;
  co_return Exclusive(o);
}

Awaitable<Reply> Runner::send(Client& c, ObjectRef o, const char *shape,
                              WOp *w, ROp *r, SendOptions options,
                              ObjectRef source)
{
  while (!options.exclusive &&
         (o->closed || o->exclusive || o->want_exclusive || !o->open_burst.empty())) {
    co_await o->event.wait();
  }

  auto& raw = w ? w->raw() : r->raw();
  if (!options.snapc.is_valid()) {
    // the OSD would refuse all that this activity sends
    failure(fmt::format("{} has a bad snap context for {}: {}", shape, o->name,
                        fmt::streamed(options.snapc)));
  }
  auto deleted = [] (const Object& o, uint64_t snap) {
    return o.world.removed_snaps.count(snap) > 0;
  };
  if ((options.snap != CEPH_NOSNAP && deleted(*o, options.snap)) ||
      std::ranges::any_of(raw.ops, [&] (const OSDOp& op) {
        return op.op.op == CEPH_OSD_OP_ROLLBACK ? deleted(*o, op.op.snap.snapid)
          : op.op.op == CEPH_OSD_OP_COPY_FROM || op.op.op == CEPH_OSD_OP_COPY_FROM2
          ? source && deleted(*source, op.op.copy_from.snapid) : false;
      })) {
    co_return snap_is_gone(raw.ops.size());
  }
  int flags = options.flags;
  if (r) {
    flags |= c.read_flags;
    if (flags & librados::OPERATION_ORDER_READS_WRITES) {
      flags &= ~(librados::OPERATION_BALANCE_READS | librados::OPERATION_LOCALIZE_READS);
    }
  }
  const ceph::real_time now = ceph::real_clock::now();
  Record rec;
  rec.shape = shape;
  rec.client = c.index;
  rec.ops.assign(raw.ops.begin(), raw.ops.end());
  rec.may_write = may_write(rec.ops);
  rec.copy = source != nullptr;
  rec.any_replica = r &&
    (flags & (librados::OPERATION_BALANCE_READS | librados::OPERATION_LOCALIZE_READS));
  rec.rwordered = flags & librados::OPERATION_ORDER_READS_WRITES;
  rec.full_try = (options.flags & librados::OPERATION_FULL_TRY) &&
    !(options.flags & librados::OPERATION_FULL_FORCE);
  rec.passes_full = options.flags &
    (librados::OPERATION_FULL_TRY | librados::OPERATION_FULL_FORCE);
  rec.env.pool = &o->pool;
  rec.env.oid = o->name;
  rec.env.snapc = options.snapc;
  rec.env.snap = options.snap;
  rec.env.client = c.inst;
  rec.env.returnvec = options.flags & librados::OPERATION_RETURNVEC;
  rec.env.ordersnap = options.flags & librados::OPERATION_ORDERSNAP;

  InFlight f(ctx);
  f.counter = &counter;
  f.io = c.ioctx(o->pool, o->nspace, o->locator);
  f.c = librados::Rados::aio_create_completion(&f, on_complete);
  vector<bufferlist> outs;
  vector<int> rvals;
  capture(raw, outs, rvals);

  if (w) {
    // CephFS and RBD say when a write was made; librados would do it here
    auto t = ceph::real_clock::to_timespec(options.mtime.value_or(now));
    w->mtime2(&t);
    rec.env.mtime = utime_t(t);
  }
  rec.start_time = now;
  rec.start = ++counter;
  rec.refused = c.fenced_at && o->answered > c.fenced_at && !rec.any_replica;
  ++o->in_flight;
  busy.insert(o.get());
  auto& record = o->burst.emplace_back(std::move(rec));
  if (int(o->burst.size()) >= this->options.max_burst) {
    o->closed = true;
  }
  std::ostringstream what;
  what << o->name << " client " << c.index << " " << shape << " " << record.ops;
  const uint64_t wait = begin_wait(what.str());
  const uint64_t resends = c.resends();

  int ret;
  if (w) {
    vector<librados::snap_t> snaps(options.snapc.snaps.begin(), options.snapc.snaps.end());
    ret = f.io.aio_operate(o->name, f.c, w, options.snapc.seq, snaps, options.flags, nullptr);
  } else {
    if (options.snap != CEPH_NOSNAP) {
      f.io.snap_set_read(options.snap);
    }
    ret = f.io.aio_operate(o->name, f.c, r, flags, nullptr);
  }
  ceph_assert(ret == 0);
  record.tid = f.c->pc->tid;
  while (!f.done) {
    co_await f.event.wait();
  }
  end_wait(wait);

  Reply reply;
  reply.rc = f.c->get_return_value();
  reply.version = f.c->get_version64();
  record.rc = reply.rc;
  record.version = reply.version;
  record.end = f.end;
  record.end_time = f.end_time;
  record.ran_again = (r || record.full_try) &&
    ((w && c.sends_writes_twice) || c.resends() != resends);
  if (reply.rc == -EBLOCKLISTED) {
    // OSDs that do not know it yet may still apply it
    record.unknown = true;
    while (!c.fenced_at) {
      co_await sleep(10ms);
    }
    record.end = std::max(record.start, c.fenced_at);
    record.end_time = ceph::real_clock::now();
  } else if (record.refused) {
    std::ostringstream ss;
    ss << "object " << o->name << " in pool " << o->pool.name
       << ": the OSD had to know that the client is blocklisted:\n" << record;
    failure(ss.str());
    record.refused = false;
  } else if (!record.any_replica && !c.fenced_at) {
    o->answered = std::max(o->answered, record.start);
  }
  if (r && reply.rc < 0) {
    // A split read has decoded the extents of its SPARSE_READs already: -EIO
    // is what a caller gets from one that did not run because another failed
    for (size_t i = 0; i < rvals.size(); ++i) {
      if (rvals[i] == -EIO && record.ops[i].op.op == CEPH_OSD_OP_SPARSE_READ && reply.rc != -EIO) {
        rvals[i] = 0;
      }
    }
  }
  if (source) {
    // The checks of the source say what it was while this ran
    const uint64_t checked = source->checked;
    while (!source->broken && (!source->open_burst.empty() ||
                               (source->in_flight && source->checked == checked))) {
      co_await source->event.wait();
    }
    if (source->broken) {
      give_up(*o);
    } else if (!find_source(record, *source)) {
      o->broken = true;
    }
  }
  record.rvals = rvals;
  record.outs = outs;
  reply.rvals = std::move(rvals);
  reply.outs = std::move(outs);
  {
    std::ostringstream ss;
    ss << o->name << ": " << record;
    last_reply = ss.str();
  }
  if (auto bad = malformed(record); !bad.empty()) {
    failure(fmt::format("no client can use this reply for object {} in pool {}:\n{}\n  {}",
                        o->name, o->pool.name, fmt::streamed(record), bad));
    o->broken = true;
    reply.rc = -EIO;
    reply.outs.assign(reply.outs.size(), {});
  }
  ++ops_done;
  covered(shape, reply.rc);
  count_ops(record);
  if (this->options.verbose) {
    log() << o->name << " " << record << std::endl;
  }

  if (--o->in_flight == 0) {
    busy.erase(o.get());
    check(*o);
    o->event.notify();
    const bool must = o->world.soft || !o->open_burst.empty();
    if (must || std::bernoulli_distribution(this->options.audit_chance)(rng)) {
      if (options.exclusive) {
        co_await audit_locked(o);
      } else {
        co_await audit(o);
      }
    }
  }
  co_return reply;
}

void Runner::note_when_full(const Object& o, const Checker& checker,
                            const vector<Record>& records)
{
  auto note = [&] (uint64_t start, bool burst, ceph::real_time from, ceph::real_time to,
                   const string& what) {
    only_when_full[{start, burst}] = {
      o.pool.id, from, to, fmt::format("object {} in pool {}:\n{}", o.name, o.pool.name, what)};
  };
  for (int i : checker.no_space) {
    auto& r = records[i];
    note(r.start, false, r.start_time, r.end_time, fmt::format("{}\n", fmt::streamed(r)));
  }
  if (checker.only_when_full) {
    // It is long. There are so many only when no OSD maps can be had.
    constexpr size_t enough = 100;
    note(records.front().start, true, records.front().start_time,
         std::ranges::max(records, {}, &Record::end_time).end_time,
         only_when_full.size() < enough ? checker.explain_in_order()
         : fmt::format("{}\n", fmt::streamed(records.front())));
  }
}

void Runner::forget_when_full()
{
  std::erase_if(only_when_full, [&] (auto& w) {
    auto& [start, op] = w;
    return full_pools.was_full(op.pool, op.from, op.to);
  });
}

void Runner::note_clock(const World& w)
{
  using namespace std::chrono;
  constexpr size_t enough = 6;
  auto& c = w.ahead;
  if (!c.known || c.most - c.least > 50ms) {
    return;                     // the op took too long
  }
  std::erase_if(clocks, [&] (auto& o) {
    return o.agrees(c) || abs(o.guess() - c.guess()) < 10ms;
  });
  clocks.insert(clocks.begin(), c);
  if (clocks.size() > enough) {
    clocks.pop_back();
  }
  if (!clock_range) {
    clock_range = {true, c.guess(), c.guess()};
  }
  clock_range->least = std::min(clock_range->least, c.guess());
  clock_range->most = std::max(clock_range->most, c.guess());
}

void Runner::check(Object& o)
{
  longest_burst = std::max<uint64_t>(longest_burst, o.burst.size());
  ++bursts;
  o.closed = false;
  if (o.broken) {
    checks_of(o).skipped += given_up.count(o.name);
    o.burst.clear();
    return;
  }
  vector<Record> records(std::make_move_iterator(o.burst.begin()),
                         std::make_move_iterator(o.burst.end()));
  o.burst.clear();
  o.before_open = std::move(o.world);
  Checker checker(o.before_open, records);
  checker.clocks = clocks;
  auto after = checker.check();
  placed_by_result += checker.placed_by_result;
  note_when_full(o, checker, records);
  if (!after && checker.undecided()) {
    o.world = o.before_open;
    undecided(o, checker);
    return;
  }
  o.order_undecided = false;
  if (checker.order_undecided) {
    order_undecided(o, checker);
  } else {
    ++checks_of(o).checked;
  }
  if (!after) {
    std::ostringstream ss;
    ss << "object " << o.name << " in pool " << o.pool.name;
    if (!o.nspace.empty()) {
      ss << " namespace " << o.nspace;
    }
    if (!o.locator.empty()) {
      ss << " locator " << o.locator;
    }
    ss << ":\n" << checker.explain() << "before that, since the last audit:\n";
    for (auto& line : o.previous) {
      ss << "  " << line << "\n";
    }
    ss << clock_hint([&] (auto skew) {
      Checker other(o.before_open, records);
      other.skew = skew;
      other.patience = 5000;
      return other.check().has_value();
    });
    failure(ss.str());
    o.broken = true;
    o.world = std::move(o.before_open);
    return;
  }
  if (o.copies) {
    remember(o, checker, records);
  }
  o.world = std::move(*after);
  note_clock(o.world);
  ++o.checked;
  for (auto& r : records) {
    std::ostringstream ss;
    ss << r;
    o.previous.push_back(ss.str());
  }
  while (o.previous.size() > 100) {
    o.previous.pop_front();
  }
  if (checker.open()) {
    o.open_burst = std::move(records);
  } else {
    o.before_open = World();
  }
}

// --- audits ---

Awaitable<Reply> Runner::raw_read(Client& c, const Object& o, ROp op,
                                  snapid_t snap, int flags)
{
  InFlight f(ctx);
  f.counter = &counter;
  f.io = c.ioctx(o.pool, o.nspace, o.locator);
  if (snap != CEPH_NOSNAP) {
    f.io.snap_set_read(snap == CEPH_SNAPDIR ? LIBRADOS_SNAP_DIR : uint64_t(snap));
  }
  f.c = librados::Rados::aio_create_completion(&f, on_complete);
  Reply reply;
  capture(op.raw(), reply.outs, reply.rvals);
  const uint64_t wait = begin_wait(o.name + " audit");
  int r = f.io.aio_operate(o.name, f.c, &op, flags, nullptr);
  ceph_assert(r == 0);
  while (!f.done) {
    co_await f.event.wait();
  }
  end_wait(wait);
  reply.rc = f.c->get_return_value();
  reply.version = f.c->get_version64();
  co_return reply;
}

Awaitable<> Runner::read_all(const Object& o, snapid_t snap,
                             ObjContent *content,
                             vector<std::pair<int, string>> *errors)
{
  using ceph::decode;
  // Which of the clients: replicas and shards are to be read as well
  Client& c = client(counter % clients.size());
  ROp op;
  op.stat2(nullptr, nullptr, nullptr);
  op.getxattrs(nullptr, nullptr);
  if (o.pool.supports_omap) {
    op.omap_get_header(nullptr, nullptr);
  }
  op.read(0, 0, nullptr, nullptr);
  auto r = co_await raw_read(c, o, std::move(op), snap, c.read_flags);
  content->rc = r.rc;
  content->version = r.version;
  if (r.rc < 0) {
    co_return;
  }
  try {
    auto p = r.outs[0].cbegin();
    decode(content->size, p);
    decode(content->mtime, p);
    p = r.outs[1].cbegin();
    decode(content->xattrs, p);
    if (o.pool.supports_omap) {
      content->omap_header = r.outs[2];
    }
    content->data = r.outs.back();
    string after;
    for (bool more = o.pool.supports_omap; more; ) {
      ROp keys;
      keys.omap_get_vals2(after, 1000, nullptr, nullptr, nullptr);
      auto k = co_await raw_read(c, o, std::move(keys), snap, c.read_flags);
      if (k.rc < 0) {
        errors->push_back({k.rc, "omap_get_vals after '" + after + "'"});
        co_return;
      }
      std::map<string, bufferlist> page;
      p = k.outs[0].cbegin();
      decode(page, p);
      decode(more, p);
      if (more && page.empty()) {
        errors->push_back({0, "omap_get_vals says there is more, but gives none"});
        co_return;
      }
      if (!page.empty()) {
        if (!after.empty() && page.begin()->first <= after) {
          errors->push_back({0, "omap_get_vals after '" + after + "' gives '" +
                             page.begin()->first + "'"});
          co_return;
        }
        after = page.rbegin()->first;
      }
      content->omap.merge(page);
    }
  } catch (ceph::buffer::error& e) {
    errors->push_back({0, string("cannot decode the reply: ") + e.what()});
  }
}

Awaitable<> Runner::audit(ObjectRef o)
{
  auto l = co_await lock_idle(o);
  co_await audit_locked(o);
}

Awaitable<> Runner::audit_locked(ObjectRef o)
{
  if (o->broken) {
    co_return;
  }
  ++audits;
  Audit real;
  real.options.omap = o->pool.supports_omap;
  real.options.mtime = !o->world.watched;
  auto& world = o->world;

  // The primary first, after all that is under way there: a write of a client
  // that is blocklisted now, too. Then no replica can be behind. When the pool
  // is full, the client would hold it back like a write.
  const uint64_t asked = ++counter;
  auto& list = real.snaps;
  ROp op;
  op.list_snaps(nullptr, nullptr);
  list.ops.assign(op.raw().ops.begin(), op.raw().ops.end());
  list.env.pool = &o->pool;
  list.env.oid = o->name;
  list.env.snap = CEPH_SNAPDIR;
  auto reply = co_await raw_read(client(0), *o, std::move(op), CEPH_SNAPDIR,
                                 librados::OPERATION_ORDER_READS_WRITES |
                                 librados::OPERATION_FULL_FORCE);
  list.rc = reply.rc;
  list.rvals = std::move(reply.rvals);
  list.outs = std::move(reply.outs);
  o->answered = std::max(o->answered, asked);

  // Read all, and then compare: it is one state
  auto read = [&] (snapid_t snap) -> Awaitable<string> {
    vector<std::pair<int, string>> errors;
    co_await read_all(*o, snap, &real.content[snap], &errors);
    if (errors.empty()) {
      co_return string();
    }
    co_return (snap == CEPH_NOSNAP ? "" : " at snapshot " + std::to_string(snap)) + ": " +
      errors[0].second +
      (errors[0].first ? " returned " + cpp_strerror(errors[0].first) : string());
  };
  string bad = co_await read(CEPH_NOSNAP);
  for (bool again = true; again && bad.empty(); ) {
    // one snapshot of each clone
    for (auto& [clone, snaps] : world.ss.clone_snaps) {
      if (bad.empty() && !snaps.empty() && std::ranges::none_of(snaps, [&] (snapid_t s) {
            return real.content.count(s);
          })) {
        bad = co_await read(snaps[counter % snaps.size()]);
      }
    }
    if (!bad.empty()) {
      break;
    }
    again = false;
    bad = real.compare(world);
    if (o->open_burst.empty()) {
      break;
    }
    Checker checker(o->before_open, o->open_burst);
    checker.clocks = clocks;
    const string wrong_times = checker.learn_times(real);
    if (!wrong_times.empty()) {
      bad = ":" + wrong_times + (bad.empty() ? "" : "\n" + bad);
    } else if (!bad.empty()) {
      // The replies left more than one state possible. The other one may have
      // clones that were not read yet.
      if (auto w = checker.check([&] (const World& w) { return real.compare(w); }); w) {
        ++chose_again;
        note_when_full(*o, checker, o->open_burst);
        if (checker.order_undecided && !o->order_undecided) {
          order_undecided(*o, checker);
        }
        if (o->copies) {
          if (!o->past.empty()) {
            o->past.back().to = counter;
          }
          o->past.push_back({o->before_open});
          remember(*o, checker, o->open_burst);
        }
        world = std::move(*w);
        bad.clear();
        again = true;
      } else if (checker.undecided()) {
        note_when_full(*o, checker, o->open_burst);
        undecided(*o, checker);
        co_return;
      }
    }
  }
  if (!bad.empty()) {
    std::ostringstream ss;
    ss << "object " << o->name << " in pool " << o->pool.name << bad
       << "\nsince the last audit:\n";
    for (auto& line : o->previous) {
      ss << "  " << line << "\n";
    }
    ss << clock_hint([&] (auto skew) {
      if (o->open_burst.empty()) {
        World other = world;
        other.slack.earlier += skew;
        other.slack.later += skew;
        return real.compare(other).empty();
      }
      Checker other(o->before_open, o->open_burst);
      other.skew = skew;
      other.patience = 5000;
      return other.learn_times(real).empty() &&
        other.check([&] (const World& w) { return real.compare(w); }).has_value();
    });
    failure(ss.str());
    o->broken = true;
    o->open_burst.clear();
    o->before_open = World();
    o->event.notify();
    co_return;
  }

  real.adopt(world);
  note_clock(world);
  if (o->copies && !o->past.empty()) {
    o->past.back().world = world;
  }
  o->open_burst.clear();
  o->before_open = World();
  o->previous.clear();
  if (options.verbose) {
    log() << o->name << " audited at v" << world.head.user_version << std::endl;
  }
}

Awaitable<> Runner::retire(ObjectRef o, SnapContext snapc)
{
  auto l = co_await lock(o);
  co_await audit_locked(o);
  if (options.cleanup && !o->broken && o->world.head.visible()) {
    WOp op;
    op.remove();
    SendOptions so;
    so.snapc = snapc;
    so.exclusive = true;
    auto reply = co_await write(client(0), o, "delete", std::move(op), so);
    if (!reply) {
      failure("cannot delete " + o->name + ": " + cpp_strerror(reply.rc));
    }
  }
}

// --- snapshots, blocklisting ---

Awaitable<std::optional<uint64_t>> Runner::create_snap(const Pool& pool)
{
  InFlight f(ctx);
  f.counter = &counter;
  f.io = client(0).ioctx(pool, "", "");
  f.c = librados::Rados::aio_create_completion(&f, on_complete);
  uint64_t snap = 0;
  const uint64_t wait = begin_wait("the creation of a snapshot");
  f.io.aio_selfmanaged_snap_create(&snap, f.c);
  while (!f.done) {
    co_await f.event.wait();
  }
  end_wait(wait);
  int r = f.c->get_return_value();
  if (r < 0) {
    failure("cannot create a snapshot: " + cpp_strerror(r));
    co_return std::nullopt;
  }
  if (options.verbose) {
    log() << "created snapshot " << snapid_t(snap) << " in pool " << pool.name << std::endl;
  }
  co_return snap;
}

Awaitable<vector<Runner::Leaving>> Runner::remove_snap(
  const Pool& pool, uint64_t snap, const vector<ObjectRef>& objects)
{
  vector<ObjectRef> gone;
  for (auto& o : objects) {
    auto l = co_await lock(o);
    while (o->copies) {
      co_await o->event.wait();
    }
    o->world.remove_snap(snap);
    if (o->world.head.whiteout && o->world.clones.empty() && !o->broken) {
      gone.push_back(o);
    }
  }
  // The OSD deletes what is left of an object with its last clone. It is a
  // different object from then on, so nothing may be sent until it did.
  vector<Leaving> leaving;
  std::sort(gone.begin(), gone.end());
  for (auto& o : gone) {
    auto l = co_await lock(o);
    // Others could make it again meanwhile, and a clone of it
    if (o->world.head.whiteout && o->world.clones.empty() && !o->broken) {
      leaving.push_back({o, std::move(l)});
    }
  }

  InFlight f(ctx);
  f.counter = &counter;
  f.io = client(0).ioctx(pool, "", "");
  f.c = librados::Rados::aio_create_completion(&f, on_complete);
  const uint64_t wait = begin_wait("the removal of a snapshot");
  f.io.aio_selfmanaged_snap_remove(snap, f.c);
  while (!f.done) {
    co_await f.event.wait();
  }
  end_wait(wait);
  int r = f.c->get_return_value();
  if (r < 0) {
    failure("cannot delete a snapshot: " + cpp_strerror(r));
    for (auto& l : leaving) {
      give_up(*l.o);
    }
    co_return vector<Leaving>();
  }
  if (options.verbose) {
    log() << "deleted snapshot " << snapid_t(snap) << " in pool " << pool.name << std::endl;
  }
  co_return leaving;
}

Awaitable<> Runner::wait_for_trim(vector<Leaving> objects)
{
  const auto start = ceph::mono_clock::now();
  auto told = start;
  for (auto& [o, lock] : objects) {
    for (;;) {
      ROp op;
      op.list_snaps(nullptr, nullptr);
      auto r = co_await raw_read(client(0), *o, std::move(op), CEPH_SNAPDIR);
      if (r.rc == -ENOENT) {
        o->world.reset_object();
        break;
      }
      // Slow is not wrong: PGs that are not clean do not trim. And when the
      // monitors have told all OSDs that a snapshot is purged, a late write that
      // has it in its context makes a clone, which stays until they scrub.
      const auto now = ceph::mono_clock::now();
      const bool enough = now - start > (stopping() ? 60s : 300s);
      if (enough || now - told > 60s) {
        told = now;
        string left = r.rc < 0 ? " " + cpp_strerror(r.rc) : "";
        if (auto snaps = r.get<obj_list_snap_response_t>(0); snaps) {
          for (auto& c : snaps->clones) {
            left += fmt::format(" {}={}", fmt::streamed(c.cloneid), fmt::streamed(c.snaps));
          }
        }
        // with what it takes to find its PG
        log() << (enough ? "gave up" : "still") << " waiting for the last clone of " << o->name
              << (o->nspace.empty() ? "" : " in namespace " + o->nspace)
              << (o->locator.empty() ? "" : " with key " + o->locator) << " to be trimmed, for "
              << std::chrono::duration_cast<std::chrono::seconds>(now - start).count()
              << " s: list_snaps gives" << left << ", deleted snapshots " << o->world.removed_snaps
              << std::endl;
      }
      if (enough) {
        ++checks_of(*o).not_trimmed;
        give_up(*o);
        break;
      }
      co_await sleep(1s);
    }
    [[maybe_unused]] auto done = std::move(lock);
  }
}

Awaitable<> Runner::blocklist(Client& victim)
{
  Client& c = client(0);
  victim.blocklisted = true;
  int r = co_await blocking([&] {
    int r = c.rados.blocklist_add(victim.rados.get_addrs(), 3600);
    for (auto& o : clients) {
      if (r == 0) {
        r = o->rados.wait_for_latest_osdmap();
      }
    }
    return r;
  });
  if (r < 0) {
    failure("cannot blocklist a client: " + cpp_strerror(r));
  }
  // Only ops that the others send from now on are sure to come after it
  victim.fenced_at = ++counter;
}

// --- running ---

void Group::start(Awaitable<> f)
{
  ++running;
  asio::co_spawn(r.context(), run(r, std::move(f)), [this] (std::exception_ptr e) {
    ceph_assert(!e);
    --running;
    event.notify();
  });
}

/// co_spawn() may let others run before it hands on an exception
Awaitable<> Group::run(Runner& r, Awaitable<> f)
{
  try {
    co_await std::move(f);
  } catch (...) {
    r.failure("a part of an activity failed", std::current_exception());
  }
}

Awaitable<> Group::wait()
{
  while (running) {
    co_await event.wait();
  }
}

bufferlist Actor::data_of(uint64_t len)
{
  // Any 16 aligned bytes say who wrote them, and where in the buffer they were
  const uint64_t tag = (rng() << 20) | (++stamp & 0xfffff);
  bufferlist b;
  ceph::buffer::ptr p(len);
  for (uint64_t i = 0; i < len; i += 8) {
    const uint64_t v = tag * 0x9e3779b97f4a7c15ull + i * 0xc2b2ae3d27d4eb4full;
    memcpy(p.c_str() + i, &v, std::min<uint64_t>(8, len - i));
  }
  b.append(std::move(p));
  return b;
}

string Actor::text(unsigned len)
{
  static const char c[] = "abcdefghijklmnopqrstuvwxyz0123456789";
  string s(len, 0);
  for (auto& x : s) {
    x = c[rand(0, sizeof(c) - 2)];
  }
  return s;
}

const vector<ActorType>& actor_types()
{
  static const vector<ActorType> types = [] {
    vector<ActorType> t;
    add_rbd_actors(t);
    add_rgw_actors(t);
    add_cephfs_actors(t);
    add_misc_actors(t);
    add_watch_actors(t);
    add_omap_actors(t);
    add_data_actors(t);
    return t;
  }();
  return types;
}

void Runner::choose_types()
{
  for (auto& t : actor_types()) {
    const bool named = std::ranges::find(options.only, t.name) != options.only.end();
    if (options.only.empty() ? t.weight <= 0 : !named) {
      continue;
    }
    const char *why = nullptr;
    if ((t.needs & ActorType::overwrites) && !data.overwrites) {
      why = "the pool only has appends";
    } else if ((t.needs & ActorType::meta_overwrites) && !meta.overwrites) {
      why = "the metadata pool only has appends";
    } else if ((t.needs & ActorType::omap) && !meta.supports_omap) {
      why = "the metadata pool has no omap";
    } else if ((t.needs & ActorType::class_reads) && !meta.class_reads()) {
      why = "class methods cannot read in the metadata pool";
    } else if ((t.needs & ActorType::data_class_reads) && !data.class_reads()) {
      why = "class methods cannot read in the pool";
    } else if ((t.needs & ActorType::replicated_meta) && meta.erasure) {
      why = "the metadata pool is erasure coded";
    }
    if (!why) {
      types.push_back(&t);
    } else if (named) {
      failure(string("activity ") + t.name + " cannot run: " + why);
    } else {
      log() << "activity " << t.name << " is left out: " << why << std::endl;
      left_out = true;
    }
  }
  if (types.empty() && !failures) {
    failure("no activity can run on these pools");
  }
}

Awaitable<> Runner::worker(int index)
{
  std::mt19937_64 rng(options.seed * 1000 + index);
  vector<int> weights;
  for (auto t : types) {
    weights.push_back(std::max(t->weight, 1));
  }
  if (types.empty()) {
    co_return;
  }
  std::discrete_distribution<size_t> choose(weights.begin(), weights.end());
  for (int n = 0; !stopping(); ++n) {
    // each once before any a second time
    vector<const ActorType*> fresh;
    std::ranges::copy_if(types, std::back_inserter(fresh), [&] (auto t) {
      return !started_types.count(t->name);
    });
    auto type = fresh.empty() ? types[choose(rng)] : fresh[rng() % fresh.size()];
    started_types.insert(type->name);
    Actor a(*this, rng(), string(type->name) + "." + std::to_string(index) + "." +
            std::to_string(n) + ".");
    if (options.verbose) {
      log() << "start " << a.id << std::endl;
    }
    try {
      co_await type->run(a);
      ++actor_runs[type->name];
    } catch (...) {
      failure("activity " + a.id + " failed", std::current_exception(), a.id);
    }
  }
}

Awaitable<> Runner::watchdog()
{
  using std::chrono::duration_cast, std::chrono::seconds;
  auto last = ceph::mono_clock::now();
  uint64_t last_ops = 0;
  while (!actors_done) {
    co_await sleep(1s);
    const auto now = ceph::mono_clock::now();
    for (auto& [id, w] : waiting) {
      if (!stuck && options.stuck_limit > 0s && now - w.since > options.stuck_limit) {
        // the client would send it again when an OSD goes, so if it is lost, it
        // was lost by an OSD that is still there
        stuck = true;
        failure(fmt::format("no reply for {} s: {}",
                            duration_cast<seconds>(now - w.since).count(), w.what));
      }
    }
    if (now - last < 30s) {
      continue;
    }
    log() << ops_done << " ops (" << (ops_done - last_ops) / 30 << "/s), "
          << waiting.size() << " in flight, " << bursts << " bursts of up to "
          << longest_burst << ", " << audits << " audits" << std::endl;
    last = now;
    last_ops = ops_done;
    for (auto& [id, w] : waiting) {
      if (now - w.since > 60s) {
        log() << "slow for " << duration_cast<seconds>(now - w.since).count()
              << "s: " << w.what << std::endl;
      }
    }
  }
}

/// The monitors keep only some of the OSD maps, so look at them as they come
Awaitable<> Runner::watch_maps()
{
  while (!workers_done) {
    co_await blocking([&] { return full_pools.update(client(0).rados); });
    forget_when_full();
    for (int i = 0; i < 3 && !workers_done; ++i) {
      co_await sleep(1s);
    }
  }
}

/// Only a full pool has no space, and only then does a client hold back ops
Awaitable<> Runner::check_when_full()
{
  int r = co_await blocking([&] { return full_pools.update(client(0).rados); });
  if (r < 0) {
    failure("cannot get the OSD maps: " + cpp_strerror(r));
    co_return;
  }
  forget_when_full();
  for (bool unknown : {true, false}) {
    int ops = 0, bursts = 0;
    string first;
    for (auto& [start, op] : only_when_full) {
      if (full_pools.unknown(op.from, op.to) == unknown) {
        ++(start.second ? bursts : ops);
        if (first.empty()) {
          first = op.what;
        }
      }
    }
    if (first.empty()) {
      continue;
    }
    const auto what = fmt::format(
      "{} ops had no space, and {} bursts did not run in the order in which a client sent them, "
      "but {}. The first is {}", ops, bursts,
      unknown ? fmt::format("nobody knows whether their pools were full, as {} OSD maps are "
                            "missing", full_pools.missing())
      : "their pools were not full at that time", first);
    if (unknown) {
      log() << what << std::endl;
    } else {
      failure(what);
    }
  }
}

Awaitable<> Runner::check_listing(const Pool& pool)
{
  // Everything was deleted, so nothing of this run may be listed. But the OSDs
  // keep a mark of a deleted object, which they list, until the snapshots that
  // it was in have been trimmed. That takes them any time.
  for (int tries = 0; ; ++tries) {
    vector<librados::ObjectItem> left;
    // A few PGs at a time: each call is one wait for the watchdog, and all PGs
    // may be slow while OSDs are killed
    constexpr int slices = 64;
    for (int n = 0; n < slices; ++n) {
      const int r = co_await blocking([&] {
        auto io = client(0).ioctx(pool, LIBRADOS_ALL_NSPACES, "");
        librados::ObjectCursor from, to;
        io.object_list_slice(io.object_list_begin(), io.object_list_end(), n, slices, &from, &to);
        while (from < to) {
          vector<librados::ObjectItem> items;
          librados::ObjectCursor next;
          if (int r = io.object_list(from, to, 1000, {}, &items, &next); r < 0) {
            return r;
          }
          std::ranges::copy_if(items, std::back_inserter(left), [&] (auto& i) {
            return i.oid.starts_with(options.prefix) && !given_up.count(i.oid);
          });
          from = next;
        }
        return 0;
      });
      covered("pgnls", r);
      if (r < 0) {
        failure("cannot list pool " + pool.name + ": " + cpp_strerror(r));
        co_return;
      }
    }
    string wrong;
    for (auto& l : left) {
      uint64_t size = 0;
      time_t mtime = 0;
      librados::snap_set_t clones;
      const int r = co_await blocking([&] {
        auto io = client(0).ioctx(pool, l.nspace, l.locator);
        io.snap_set_read(LIBRADOS_SNAP_DIR);
        io.list_snaps(l.oid, &clones);
        io.snap_set_read(LIBRADOS_SNAP_HEAD);
        return io.stat(l.oid, &size, &mtime);
      });
      if (r != -ENOENT) {
        wrong = fmt::format("{}: stat {}, size {}, mtime {}, snap seq {}, {} clones",
                            l.oid, r, size, mtime, clones.seq,
                            clones.clones.size());
      }
    }
    if (wrong.empty()) {
      co_return;
    }
    if (tries == 10) {
      failure("deleted objects are listed in pool " + pool.name + ", one is " + wrong);
      co_return;
    }
    co_await sleep(1s);
  }
}

Awaitable<> Runner::all_workers()
{
  Group watch(*this);
  watch.start(watchdog());
  Group maps(*this);
  maps.start(watch_maps());
  Group g(*this);
  choose_types();
  for (int i = 0; i < options.workers; ++i) {
    g.start(worker(i));
  }
  co_await g.wait();
  if (!failures && options.cleanup) {
    co_await check_listing(data);
    if (meta.id != data.id) {
      co_await check_listing(meta);
    }
  }
  workers_done = true;
  co_await maps.wait();
  if (!failures) {
    co_await check_when_full();
  }
  if (!failures) {
    check_undecided();
  }
  if (!failures && !ops_done) {
    failure("nothing was sent");
  }
  actors_done = true;
  co_await watch.wait();
}

int Runner::run()
{
  started = ceph::mono_clock::now();
  asio::co_spawn(ctx, all_workers(), [this] (std::exception_ptr e) {
    if (e) {
      failure("cannot go on", e);
      give_up_all();
    }
  });
  // With a failure, do not wait for ops that may never finish
  ceph::mono_time gave_up{};
  while (!actors_done || !ctx.stopped()) {
    if (ctx.run_for(1s) == 0 && ctx.stopped()) {
      break;
    }
    const auto now = ceph::mono_clock::now();
    if (failures >= options.max_failures || stuck) {
      if (gave_up == ceph::mono_time{}) {
        gave_up = now;
      } else if (now - gave_up > 60s) {
        give_up_all();
      }
    }
  }
  report();
  return failures;
}

void Runner::count_ops(const Record& r)
{
  for (size_t i = 0; i < r.ops.size(); ++i) {
    const auto& op = r.ops[i];
    string name = ceph_osd_op_name(op.op.op);
    if (op.op.op == CEPH_OSD_OP_CALL) {
      auto p = op.indata.cbegin();
      string cls, method;
      p.copy(op.op.cls.class_len, cls);
      p.copy(op.op.cls.method_len, method);
      name += " " + cls + "." + method;
    }
    auto& c = ops_covered[name];
    ++(r.rc < 0 ? c.failed : c.ok);
  }
}

/// What clients try on any pool, although some cannot do it
bool Runner::refused_by_pool(const string& name) const
{
  static const std::set<string> without_class_reads = {"sparsify", "call rbd.sparsify"};
  return !data.class_reads() && without_class_reads.count(name);
}

/// Clients send these to be refused
bool Runner::always_refused(const string& name) const
{
  static const std::set<string> names = {
    "guard-crypto-create",
    // only watchers have an instance, and nobody watches this object
    "call rbd.mirror_image_instance_get",
  };
  return names.count(name) || refused_by_pool(name);
}

int Runner::missing_coverage() const
{
  // One that was sent less often may have lost every race
  constexpr uint64_t enough = 100;
  int missing = 0;
  for (auto t : types) {
    if (!actor_runs.count(t->name)) {
      std::cout << "activity " << t->name << " was never completed" << std::endl;
      ++missing;
    }
  }
  for (auto [what, all] : {std::pair("shape", &coverage), std::pair("op", &ops_covered)}) {
    for (auto& [name, n] : *all) {
      if (!n.ok && n.failed >= enough && !always_refused(name)) {
        std::cout << what << " " << name << " was sent " << n.failed
                  << " times and never succeeded" << std::endl;
        ++missing;
      }
    }
  }
  return missing;
}

int Runner::missing_shapes(const vector<string>& shapes) const
{
  int missing = 0;
  for (auto& s : shapes) {
    auto c = coverage.find(s);
    if (c != coverage.end() && c->second.ok) {
      continue;
    }
    std::cout << "shape " << s;
    if (refused_by_pool(s)) {
      std::cout << " cannot succeed on this pool" << std::endl;
    } else if (c == coverage.end() && left_out) {
      std::cout << " was not sent, maybe because of the activities that are left out"
                << std::endl;
    } else {
      std::cout << " never succeeded" << std::endl;
      ++missing;
    }
  }
  return missing;
}

void Runner::report()
{
  std::cout << "\n" << std::left;
  for (auto& [name, n] : actor_runs) {
    std::cout << "actor " << std::setw(28) << name << " " << n << "\n";
  }
  for (auto [what, all, width] : {std::tuple("shape", &coverage, 32),
                                  std::tuple("op", &ops_covered, 35)}) {
    for (auto& [name, n] : *all) {
      std::cout << what << " " << std::setw(width) << name << " ok " << std::setw(8)
                << n.ok << " failed " << n.failed << "\n";
    }
    for (auto& [name, n] : *all) {
      if (!n.ok) {
        std::cout << what << " " << name << " NEVER SUCCEEDED"
                  << (always_refused(name) ? ", as it should be" : "") << "\n";
      }
    }
  }
  for (auto& [name, n] : checks) {
    if (n.undecided) {
      std::cout << name << ": " << n.undecided << " bursts UNDECIDED and " << n.skipped
                << " after them not checked, " << n.checked << " checked\n";
    }
    if (n.not_trimmed) {
      std::cout << name << ": " << n.not_trimmed
                << " deleted objects given up, as their last clone was NOT TRIMMED\n";
    }
  }
  if (!longest.what.empty()) {
    std::cout << "\nthe longest wait: "
              << std::chrono::duration<double>(longest_wait).count() << " s for "
              << longest.what << "\n";
  }
  if (!first_failure.empty()) {
    std::cout << "\nthe first failure: " << first_failure << "\n\n";
  }
  if (clock_range) {
    using seconds = std::chrono::duration<double>;
    std::cout << fmt::format("the clocks of the OSDs were {:+.3f} to {:+.3f} s ahead\n",
                             seconds(clock_range->least).count(),
                             seconds(clock_range->most).count());
  }
  std::cout << ops_done << " ops in " << bursts << " bursts of up to "
            << longest_burst << "; " << audits << " audits; "
            << placed_by_result << " replies without a version; "
            << chose_again << " audits that chose another state; "
            << coverage.size() << " shapes; " << failures << " failures"
            << std::endl;
}

} // namespace client_ops
