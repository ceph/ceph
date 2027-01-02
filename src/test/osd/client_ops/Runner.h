// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:nil -*-
// vim: ts=8 sw=2 sts=2 expandtab

/*
 * ceph_test_rados_client_ops: sends ops, and checks all replies.
 *
 * Everything here runs on one thread. The clients' activities are coroutines
 * ("actors"): they say what is sent, when, and by which client, and need not
 * check anything themselves.
 *
 * Ops on an object are checked in bursts: from the first op on an idle object
 * until it is idle again. If that takes long, new ops wait a moment.
 */

#pragma once

#include <deque>
#include <functional>
#include <map>
#include <random>
#include <set>
#include <source_location>

#include <boost/asio/awaitable.hpp>
#include <boost/asio/co_spawn.hpp>
#include <boost/asio/detached.hpp>
#include <boost/asio/io_context.hpp>
#include <boost/asio/redirect_error.hpp>
#include <boost/asio/steady_timer.hpp>
#include <boost/asio/use_awaitable.hpp>

#include "Checker.h"
#include "Cluster.h"

namespace client_ops {

template <typename T = void>
using Awaitable = boost::asio::awaitable<T>;

/// Wakes the coroutines that wait for something to change
class Event {
  boost::asio::steady_timer timer;
public:
  explicit Event(boost::asio::io_context& ctx)
    : timer(ctx, boost::asio::steady_timer::time_point::max()) {}
  void notify() { timer.cancel(); }
  Awaitable<> wait() {
    boost::system::error_code ec;
    co_await timer.async_wait(
      boost::asio::redirect_error(boost::asio::use_awaitable, ec));
  }
};

/// What the actor gets back
struct Reply {
  int rc = 0;
  uint64_t version = 0;
  std::vector<int> rvals;
  std::vector<bufferlist> outs;

  explicit operator bool() const { return rc >= 0; }
  /// Decode the output of an op. Empty when there is none, such as in the
  /// reply to a resent write.
  template <typename T>
  std::optional<T> get(size_t op) const {
    using ceph::decode;
    if (rc < 0 || op >= outs.size() || !outs[op].length()) {
      return std::nullopt;
    }
    T t;
    auto p = outs[op].cbegin();
    decode(t, p);
    return t;
  }
};

/// An object under test
struct Object {
  Object(boost::asio::io_context& ctx, const Pool& pool, std::string name,
         std::string nspace, std::string locator)
    : pool(pool), name(std::move(name)), nspace(std::move(nspace)),
      locator(std::move(locator)), event(ctx) {}

  const Pool& pool;
  const std::string name;
  const std::string nspace;
  const std::string locator;

  /// Known to be right: as of the last time the object was idle
  World world;

  // --- for the runner ---
  std::deque<Record> burst;
  int in_flight = 0;
  bool closed = false;          ///< the burst is long enough: new ops wait
  bool exclusive = false;
  int want_exclusive = 0;
  Event event;
  uint64_t checked = 0;
  /// The last burst, until an audit, if its replies do not tell all that it did
  std::vector<Record> open_burst;
  World before_open;
  bool order_undecided = false;         ///< of the last burst: it was counted
  bool broken = false;          ///< nothing is known of it any more
  /// When the last op was sent that the primary answered, of those of clients
  /// that are not fenced: since then it has a map that says who is
  uint64_t answered = 0;
  std::deque<std::string> previous;     ///< ops since the last audit, for messages
  int copies = 0;               ///< in flight, from this object to others
  /// What it has been since the first of these copies was sent, and when
  struct Past {
    World world;
    uint64_t from = 0;          ///< the start of the write that made it
    uint64_t to = UINT64_MAX;   ///< the end of the write that replaced it
  };
  std::deque<Past> past;
};
using ObjectRef = std::shared_ptr<Object>;

/// Nobody else sends ops to the object while this exists
class Exclusive {
  ObjectRef o;
public:
  explicit Exclusive(ObjectRef o) : o(std::move(o)) {}
  Exclusive(Exclusive&&) = default;
  Exclusive& operator=(Exclusive&&) = delete;
  ~Exclusive() {
    if (o) {
      o->exclusive = false;
      o->event.notify();
    }
  }
};

struct SendOptions {
  SnapContext snapc;
  snapid_t snap = CEPH_NOSNAP;
  int flags = 0;                ///< librados::OPERATION_*
  bool exclusive = false;       ///< the caller holds the object
  std::optional<ceph::real_time> mtime; ///< of a write that keeps an older one
};

struct Options {
  uint64_t seed = 0;
  std::string prefix;
  std::chrono::seconds runtime{60};
  uint64_t max_ops = 0;
  int workers = 16;
  int clients = 4;
  int max_burst = 64;
  double audit_chance = 0.1;
  int max_failures = 1;
  std::chrono::seconds stuck_limit{600};  ///< for a reply; 0: none
  bool verbose = false;
  bool cleanup = true;
  std::vector<std::string> only;        ///< actors; empty: all
};

class Runner {
public:
  Runner(const Options& options, Pool data, Pool meta);

  int connect();
  /// Returns the number of failures
  int run();
  /// Print what these pools allow and was not covered; returns how much that is
  int missing_coverage() const;
  /// The same for shapes that have to succeed
  int missing_shapes(const std::vector<std::string>& shapes) const;

  boost::asio::io_context& context() { return ctx; }
  Client& client(int index) { return *clients[index % clients.size()]; }
  int num_clients() const { return clients.size(); }
  /// One more client, for an actor that will have it blocklisted
  Awaitable<std::unique_ptr<Client>> extra_client();

  ObjectRef object(const Pool& pool, const std::string& name,
                   const std::string& nspace = {},
                   const std::string& locator = {});

  /// Send a vector and wait for the reply. shape is its id in the catalogue.
  Awaitable<Reply> write(Client& c, ObjectRef o, const char *shape, WOp op,
                         SendOptions options = {});
  Awaitable<Reply> read(Client& c, ObjectRef o, const char *shape, ROp op,
                        SendOptions options = {});
  /// A write with a COPY_FROM of source. Others may use both meanwhile, but
  /// source must never be the target of a copy.
  Awaitable<Reply> copy(Client& c, ObjectRef o, ObjectRef source,
                        const char *shape, WOp op, SendOptions options = {});

  Awaitable<Exclusive> lock(ObjectRef o);
  /// Read all there is in the object and its clones, and compare
  Awaitable<> audit(ObjectRef o);
  Awaitable<> audit_locked(ObjectRef o);
  /// The last audit, then delete it unless it is to stay
  Awaitable<> retire(ObjectRef o, SnapContext snapc = {});

  Awaitable<std::optional<uint64_t>> create_snap(const Pool& pool);
  /// A deleted object that goes with its last clone
  struct Leaving {
    ObjectRef o;
    Exclusive lock;
  };
  /// Delete a snapshot that the objects have been written with. Only one at a time
  /// may be on its way for the same objects: it waits for their locks before it
  /// sends anything. See Snaps::remove_id().
  Awaitable<std::vector<Leaving>> remove_snap(const Pool& pool, uint64_t snap,
                                              const std::vector<ObjectRef>& objects);
  /// Hold the objects until the OSDs have trimmed them. Others can go on.
  Awaitable<> wait_for_trim(std::vector<Leaving> objects);
  /// Fence a client as RBD and CephFS do: nothing it has sent may take effect
  /// once this returns
  Awaitable<> blocklist(Client& victim);

  Awaitable<> sleep(std::chrono::milliseconds t);
  /// Run a blocking librados call on another thread
  Awaitable<int> blocking(std::function<int()> f,
                          std::source_location where = std::source_location::current());

  bool stopping() const;
  /// Count an op that does not go through read() or write()
  void covered(const std::string& shape, int rc) {
    auto& c = coverage[shape];
    ++(rc < 0 ? c.failed : c.ok);
  }
  /// The cluster did something wrong
  void failure(const std::string& what);
  /// The same when an exception ended an activity: most likely it could not make
  /// sense of a reply. ids: how the names of its objects start, if known.
  void failure(const std::string& activity, const std::exception_ptr& e,
               const std::string& ids = {});
  /// It leaves parts running, which use what was destroyed: failure() comes next,
  /// before any of them, and does not return
  void parts_are_left() { left_parts = true; }
  /// Print the report, and end without waiting for anything
  [[noreturn]] void give_up_all();
  std::ostream& log();

  const Options options;
  const Pool data;
  const Pool meta;

private:
  boost::asio::io_context ctx;
  std::mt19937_64 rng;                  ///< for when to audit
  std::vector<std::unique_ptr<Client>> clients;
  int next_client = 0;
  std::atomic<uint64_t> counter{0};
  int failures = 0;
  std::string first_failure;
  uint64_t ops_done = 0;
  uint64_t bursts = 0, audits = 0, placed_by_result = 0, longest_burst = 0;
  ceph::mono_time started;
  struct Count { uint64_t ok = 0, failed = 0; };
  std::map<std::string, Count> coverage;
  std::map<std::string, Count> ops_covered;  ///< each op, class methods by name
  void count_ops(const Record& r);
  bool refused_by_pool(const std::string& name) const;
  bool always_refused(const std::string& name) const;
  std::map<std::string, uint64_t> actor_runs;
  std::vector<const struct ActorType*> types;           ///< that may run
  bool left_out = false;                ///< some that these pools do not allow
  std::set<std::string> started_types;
  struct Waiting { std::string what; ceph::mono_time since; };
  std::map<uint64_t, Waiting> waiting;
  Waiting longest;                      ///< a wait that is over
  ceph::timespan longest_wait{0};
  uint64_t begin_wait(const std::string& what);
  void end_wait(uint64_t id);
  bool stuck = false;                   ///< an op was not answered in time
  /// What only a full pool can explain, until an OSD map says that it was full: an
  /// op that was refused, or a burst that did not run in the order of a client
  struct OnlyWhenFull {
    int64_t pool;
    ceph::real_time from, to;
    std::string what;
  };
  /// By the start of the op or the burst, and whether it is a burst
  std::map<std::pair<uint64_t, bool>, OnlyWhenFull> only_when_full;
  void note_when_full(const Object& o, const Checker& checker,
                      const std::vector<Record>& records);
  void forget_when_full();
  std::vector<ClockOffset> clocks;      ///< those that differ, the last one seen first
  std::optional<ClockOffset> clock_range;
  void note_clock(const World& w);
  FullPools full_pools;
  uint64_t chose_again = 0;             ///< audits that did not fit the likely state
  std::set<std::string> given_up;       ///< objects that may still be there
  std::string last_reply;               ///< the op that was answered last
  std::set<const Object*> busy;         ///< with ops in flight
  bool left_parts = false;
  bool workers_done = false;
  bool actors_done = false;

  /// How many bursts of an activity were checked
  struct Checks {
    uint64_t checked = 0;
    uint64_t undecided = 0;             ///< too many orders to try
    uint64_t skipped = 0;               ///< on an object after one of those
    uint64_t not_trimmed = 0;           ///< objects that nobody waits for any more
  };
  std::map<std::string, Checks> checks;
  Checks& checks_of(const Object& o);
  void undecided(Object& o, const Checker& checker);
  void order_undecided(Object& o, const Checker& checker);
  /// Nothing was wrong, but nobody knows any more what is in the object
  void give_up(Object& o);
  void check_undecided();

  Awaitable<Reply> send(Client& c, ObjectRef o, const char *shape, WOp *w,
                        ROp *r, SendOptions options, ObjectRef source);
  bool find_source(Record& r, const Object& source);
  void remember(Object& o, const Checker& checker, const std::vector<Record>& records);
  void check(Object& o);
  Awaitable<Exclusive> lock_idle(ObjectRef o);
  void choose_types();
  Awaitable<> check_when_full();
  Awaitable<> watch_maps();
  /// Send without a check
  Awaitable<Reply> raw_read(Client& c, const Object& o, ROp op, snapid_t snap,
                            int flags = 0);
  Awaitable<> read_all(const Object& o, snapid_t snap, ObjContent *content,
                       std::vector<std::pair<int, std::string>> *errors);
  Awaitable<> worker(int index);
  Awaitable<> watchdog();
  Awaitable<> all_workers();
  Awaitable<> check_listing(const Pool& pool);
  void report();
};

/// Coroutines that run at the same time, as part of one actor
class Group {
  Runner& r;
  Event event;
  int running = 0;
public:
  explicit Group(Runner& r) : r(r), event(r.context()) {}
  /// They use what is about to go, so there is no way to go on without them
  ~Group() {
    if (running && std::uncaught_exceptions()) {
      r.parts_are_left();
    } else if (running) {
      r.failure("an activity ended while parts of it were running");
      r.give_up_all();
    }
  }
  void start(Awaitable<> f);
  Awaitable<> wait();
private:
  static Awaitable<> run(Runner& r, Awaitable<> f);
};

/// What an actor has to work with
struct Actor {
  Actor(Runner& r, uint64_t seed, std::string id)
    : r(r), data(r.data), meta(r.meta), rng(seed), id(std::move(id)) {}

  Runner& r;
  const Pool& data;
  const Pool& meta;
  std::mt19937_64 rng;
  std::string id;               ///< starts the names of its objects

  /// lo <= n <= hi
  uint64_t rand(uint64_t lo, uint64_t hi) {
    return std::uniform_int_distribution<uint64_t>(lo, hi)(rng);
  }
  bool chance(double p) { return std::bernoulli_distribution(p)(rng); }
  template <typename C>
  auto& pick(C& c) { return c[rand(0, std::size(c) - 1)]; }
  template <typename T>
  T pick(std::initializer_list<T> l) { return *(l.begin() + rand(0, l.size() - 1)); }
  Client& client() { return r.client(rand(0, r.num_clients() - 1)); }

  /// Data that can be told from all other data, and is not all the same
  bufferlist data_of(uint64_t len);
  std::string text(unsigned len);       ///< letters and digits
  bufferlist bl(const std::string& s) { bufferlist b; b.append(s); return b; }
  ObjectRef object(const std::string& name, const std::string& nspace = {},
                   const std::string& locator = {}) {
    return r.object(data, id + name, nspace, locator);
  }
  ObjectRef meta_object(const std::string& name, const std::string& nspace = {},
                        const std::string& locator = {}) {
    return r.object(meta, id + name, nspace, locator);
  }
  /// Until the actor is done
  void keep(std::shared_ptr<void> p) { kept.push_back(std::move(p)); }
private:
  uint64_t stamp = 0;
  std::vector<std::shared_ptr<void>> kept;
};

/// A client activity to run at random, with others
struct ActorType {
  const char *name;
  int weight;
  enum Needs : unsigned {
    nothing = 0,
    overwrites = 1,     ///< of the data pool
    omap = 2,           ///< of the metadata pool
    class_reads = 4,    ///< of the metadata pool
    data_class_reads = 8,
    replicated_meta = 16,
    meta_overwrites = 32,       ///< of the metadata pool
  };
  unsigned needs;
  std::function<Awaitable<>(Actor&)> run;
};
const std::vector<ActorType>& actor_types();
void add_rbd_actors(std::vector<ActorType>& types);
void add_rgw_actors(std::vector<ActorType>& types);
void add_cephfs_actors(std::vector<ActorType>& types);
void add_misc_actors(std::vector<ActorType>& types);
void add_watch_actors(std::vector<ActorType>& types);
void add_omap_actors(std::vector<ActorType>& types);
void add_data_actors(std::vector<ActorType>& types);

} // namespace client_ops
