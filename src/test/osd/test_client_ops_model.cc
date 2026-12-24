// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:nil -*-
// vim: ts=8 sw=2 sts=2 expandtab

/*
 * The model and the checker of ceph_test_rados_client_ops: that they accept
 * what an OSD may answer, and nothing else.
 */

#include <numeric>
#include <random>

#include <fmt/format.h>

#include "gtest/gtest.h"

#include "acconfig.h"
#include "cls/lock/cls_lock_ops.h"
#include "cls/log/cls_log_ops.h"
#include "cls/refcount/cls_refcount_client.h"
#include "cls/version/cls_version_ops.h"
#include "cls/2pc_queue/cls_2pc_queue_ops.h"
#include "cls/fifo/cls_fifo_ops.h"
#include "cls/otp/cls_otp_ops.h"
#include "cls/queue/cls_queue_ops.h"
#include "cls/rgw/cls_rgw_ops.h"
#include "cls/rgw_gc/cls_rgw_gc_ops.h"
#include "cls/sem_set/ops.h"

#include "client_ops/Checker.h"
#include "client_ops/Cluster.h"

using namespace client_ops;
using namespace std::chrono_literals;
using std::string;
using std::vector;

namespace {

bufferlist bl(const string& s)
{
  bufferlist b;
  b.append(s);
  return b;
}

class ClientOpsModel : public ::testing::Test {
protected:
  Pool pool;
  World base;
  vector<Record> burst;
  uint64_t counter = 0;

  /// In flight at the same time as all others, unless start and end are set
  template <typename Op>
  Record& add(Op& op, int rc, uint64_t version, bool write) {
    auto& r = burst.emplace_back();
    r.shape = "test";
    r.ops.assign(op.raw().ops.begin(), op.raw().ops.end());
    r.may_write = write;
    r.env.pool = &pool;
    r.env.oid = "o";
    r.start = ++counter;
    r.end = 1000;
    r.start_time = r.end_time = ceph::real_clock::now();
    r.rc = rc;
    r.version = version;
    r.rvals.resize(r.ops.size());
    r.outs.resize(r.ops.size());
    return r;
  }
  Record& write(uint64_t off, const string& data, uint64_t version) {
    WOp op;
    op.write(off, bl(data));
    return add(op, 0, version, true);
  }
  Record& remove(int rc, uint64_t version) {
    WOp op;
    op.remove();
    return add(op, rc, version, true);
  }
  Record& read(const string& data, uint64_t version) {
    ROp op;
    op.read(0, 100, nullptr, nullptr);
    auto& r = add(op, 0, version, false);
    r.outs[0] = bl(data);
    return r;
  }
  /// Of an object with this version, by a client of its own
  Record& copy(const string& data, uint64_t version) {
    auto source = std::make_shared<Obj>();
    source->exists = true;
    source->size = data.size();
    source->user_version = version;
    source->data.write(0, make_value(bl(data)));
    WOp op;
    op.raw().copy_from2(object_t("s"), CEPH_NOSNAP, object_locator_t(), 0,
                        CEPH_OSD_COPY_FROM_FLAG_TRUNCATE_SEQ, 1, -1ull, 0);
    auto& r = add(op, 0, version, true);
    r.copy = true;
    r.client = 1;
    r.env.source = [source] (const string&, snapid_t) { return source.get(); };
    return r;
  }
  Record& read_enoent() {
    ROp op;
    op.read(0, 100, nullptr, nullptr);
    return add(op, -ENOENT, 0, false);
  }
  void start_from_nothing() {
    base = World();
    burst.clear();
  }
  /// One after the other
  static void after(Record& later, const Record& earlier) {
    later.start = earlier.end + 1;
    later.end = later.start + 1000;
  }
  std::optional<World> check() {
    Checker checker(base, burst);
    auto w = checker.check();
    explained = w ? "" : checker.explain();
    only_when_full = checker.only_when_full;
    return w;
  }
  string explained;
  bool only_when_full = false;

  /// What the head becomes when all goes one by one
  void apply(WOp& op, SnapContext snapc = {}) {
    OpEnv env;
    env.pool = &pool;
    env.oid = "o";
    env.snapc = snapc;
    env.now = ceph::real_clock::now();
    vector<OSDOp> ops(op.raw().ops.begin(), op.raw().ops.end());
    World next;
    Exec exec(base, ops, env);
    const auto result = exec.run(base.version + 1, &next);
    EXPECT_EQ("", result.undefined);
    EXPECT_EQ(0, result.rc);
    if (result.modified) {
      base = next;
    }
  }
  string head() { return base.head.data.read(0, base.head.size).to_str(); }
};

/// With an OSD: the same model, but with a clock, versions and random numbers of
/// its own, which the checker is not told.
class ClientOpsUnknowns : public ClientOpsModel {
protected:
  const ceph::real_time begin = ceph::real_clock::now();
  World osd;
  uint64_t pg_version = 0;      ///< of the last write
  uint64_t errors = 0;          ///< that were logged since, and used up versions
  uint64_t seed = 1ull << 40;
  std::chrono::milliseconds osd_ahead{0};       ///< the clock of the primary

  /// Sent at one time, answered at another; the OSD ran it in between
  struct When { std::chrono::milliseconds sent, answered, ran; };

  OpResult run_on_osd(const vector<OSDOp>& ops, OpEnv env, std::chrono::milliseconds ran) {
    env.pool = &pool;
    env.oid = "o";
    env.now = begin + ran + osd_ahead;
    env.cls_version = pg_version;
    env.seed = ++seed;
    World next;
    const uint64_t version = pg_version + errors + 1;
    Exec exec(osd, ops, env);
    auto result = exec.run(version, &next);
    EXPECT_EQ("", result.undefined);
    if (result.modified) {
      osd = next;
      pg_version = version;
      errors = 0;
    } else if (result.rc < 0 && may_write(ops)) {
      ++errors;
    }
    return result;
  }
  /// The tests call these one by one, in the order in which the OSD runs them
  template <typename Op>
  Record& run(Op& op, When when, int client = 0, SnapContext snapc = {},
              snapid_t snap = CEPH_NOSNAP) {
    vector<OSDOp> ops(op.raw().ops.begin(), op.raw().ops.end());
    OpEnv env;
    if (!no_mtime) {
      env.mtime = utime_t(begin + when.sent);
    }
    env.client.name = entity_name_t::CLIENT(100 + client);
    env.snapc = snapc;
    env.snap = snap;
    const auto result = run_on_osd(ops, env, when.ran);
    const bool write = may_write(ops);
    auto& r = add(op, result.rc, result.modified ? pg_version : osd.head.user_version, write);
    if (result.rc < 0 && !write) {
      r.version = 0;
    }
    r.client = client;
    env.pool = &pool;
    env.oid = "o";
    r.env = env;
    r.start = when.sent.count() * 100 + ++counter;
    r.end = when.answered.count() * 100 + ++counter;
    r.start_time = begin + when.sent;
    r.end_time = begin + when.answered;
    r.rvals = result.rvals;
    r.outs.clear();
    for (auto& o : result.outs) {
      r.outs.push_back(o.bl);
    }
    return r;
  }
  /// Its client was blocklisted before the reply came
  static void fence(Record& r) {
    r.unknown = true;
    r.rc = -EBLOCKLISTED;
    r.version = 0;
    r.outs.assign(r.ops.size(), {});
  }

  static ObjContent content(const Obj *o) {
    ObjContent c;
    if (!o || !o->visible()) {
      c.rc = -ENOENT;
      return c;
    }
    c.size = o->size;
    c.mtime = o->mtime;
    c.version = o->user_version;
    c.data = o->data.read(0, c.size);
    if (o->omap_header) {
      c.omap_header = o->omap_header->bl;
    }
    for (auto& [k, v] : *o->xattrs) {
      c.xattrs[k] = v->bl;
    }
    for (auto& [k, v] : *o->omap) {
      c.omap[k] = v->bl;
    }
    return c;
  }
  ObjContent content() const { return content(&osd.head); }
  Audit audit(std::initializer_list<uint64_t> snaps = {}) {
    Audit a;
    ROp op;
    op.list_snaps(nullptr, nullptr);
    a.snaps.ops.assign(op.raw().ops.begin(), op.raw().ops.end());
    a.snaps.env.pool = &pool;
    a.snaps.env.oid = "o";
    a.snaps.env.snap = CEPH_SNAPDIR;
    const auto result = run_on_osd(a.snaps.ops, a.snaps.env, 0ms);
    a.snaps.rc = result.rc;
    a.snaps.outs.push_back(result.outs[0].bl);
    a.content[CEPH_NOSNAP] = content();
    for (snapid_t s : snaps) {
      a.content[s] = content(osd.at_snap(s));
    }
    return a;
  }

  /// Why the replies and the audit cannot be right, or nothing. If they can, the
  /// next burst can begin with what they tell.
  string wrong(const Audit& a) {
    vector<Record> sent;
    for (auto& r : burst) {
      sent.insert(std::ranges::upper_bound(sent, r.start, {}, &Record::start), r);
    }
    Checker checker(base, sent);
    auto w = checker.check();
    needs_audit = checker.open();
    undecided = checker.undecided();
    steps = checker.steps;
    if (!w) {
      return checker.explain();
    }
    auto bad = a.compare(*w);
    Checker again(base, sent);
    const string wrong_times = checker.open() ? again.learn_times(a) : "";
    if (!wrong_times.empty()) {
      return wrong_times + bad;
    }
    if (!bad.empty() && checker.open()) {
      if (auto other = again.check([&] (const World& w) { return a.compare(w); }); other) {
        w = other;
        bad.clear();
      }
      undecided = again.undecided();
      steps += again.steps;
    }
    if (bad.empty()) {
      a.adopt(*w);
      after = *w;
    }
    return bad;
  }
  string wrong(const ObjContent& head) {
    auto a = audit();
    a.content[CEPH_NOSNAP] = head;
    return wrong(a);
  }
  string wrong() { return wrong(audit()); }
  bool needs_audit = false;     ///< said the checker the last time
  bool undecided = false;       ///< and that there were too many orders
  int steps = 0;                ///< how long it took
  bool no_mtime = false;        ///< for the next ops, as the MDS sends some
  World after;
  void next_burst() {
    base = after;
    burst.clear();
  }
  /// The OSD and the model start with this
  void start_with(const World& w) {
    base = osd = w;
    pg_version = w.version;
    burst.clear();
  }

  static WOp log_add(ceph::real_time t, const vector<string>& names) {
    cls::log::ops::add_op add;
    for (auto& n : names) {
      add.entries.emplace_back(t, "section", n, bl("data of " + n));
    }
    WOp op;
    op.call("log", "add", add);
    return op;
  }
  static WOp lock(ClsLockType type, const string& cookie, int seconds,
                  const string& name = "l") {
    cls_lock_lock_op l;
    l.name = name;
    l.type = type;
    l.cookie = cookie;
    l.duration = utime_t(seconds, 0);
    l.flags = LOCK_FLAG_MAY_RENEW;
    WOp op;
    op.call("lock", "lock", l);
    return op;
  }
  /// Without an epoch, that is the time at which the OSD runs it
  static WOp link_olh(const string& instance, uint64_t epoch = 0) {
    // rgw_cls_link_olh_op, whose zones_trace would need more than its header
    bufferlist in;
    using ceph::encode;
    ENCODE_START(5, 1, in);
    encode(cls_rgw_obj_key("key", instance), in);
    encode(string("olh"), in);                          // olh_tag
    encode(true, in);                                   // delete_marker
    encode("tag of " + instance, in);                   // op_tag
    encode(rgw_bucket_dir_entry_meta(), in);
    encode(epoch, in);
    encode(false, in);                                  // log_op
    encode(uint16_t(0), in);                            // bilog_flags
    encode(uint64_t(0), in);
    encode(ceph::real_time(), in);                      // unmod_since
    encode(false, in);                                  // high_precision_time
    encode(std::set<string>(), in);                     // zones_trace
    ENCODE_FINISH(in);
    WOp op;
    op.call("rgw", "bucket_link_olh", in);
    return op;
  }
  /// A queue with a ring of this size, from offset 1024
  static WOp gc_init(size_t ring) {
    cls_rgw_gc_queue_init_op how;
    how.size = ring;
    WOp op;
    op.create(false);
    op.call("rgw_gc", "rgw_gc_queue_init", how);
    return op;
  }
  static WOp gc_enqueue(const string& tag, uint32_t seconds) {
    cls_rgw_gc_set_entry_op entry;
    entry.info.tag = tag;
    entry.expiration_secs = seconds;
    WOp op;
    op.call("rgw_gc", "rgw_gc_queue_enqueue", entry);
    return op;
  }
  /// Of an entry: a mark and the length come before it. The time is at its end.
  static size_t gc_length(const cls_rgw_gc_obj_info& info) {
    bufferlist bl;
    encode(info, bl);
    return 2 + 8 + bl.length();
  }
  static ROp gc_list(bool expired_only, const string& marker = {}) {
    cls_rgw_gc_list_op l;
    l.max = 10;
    l.marker = marker;
    l.expired_only = expired_only;
    ROp op;
    op.call("rgw_gc", "rgw_gc_queue_list_entries", l);
    return op;
  }
  static ROp read_olh_log() {
    rgw_cls_read_olh_log_op r;
    r.olh.name = "key";
    r.olh_tag = "olh";
    ROp op;
    op.call("rgw", "bucket_read_olh_log", r);
    return op;
  }
  static WOp unlock(const string& cookie, const string& name = "l") {
    cls_lock_unlock_op u;
    u.name = name;
    u.cookie = cookie;
    WOp op;
    op.call("lock", "unlock", u);
    return op;
  }
  static ROp assert_locked(const string& cookie) {
    cls_lock_assert_op a;
    a.name = "l";
    a.type = ClsLockType::EXCLUSIVE;
    a.cookie = cookie;
    ROp op;
    op.call("lock", "assert_locked", a);
    return op;
  }
  static WOp version_inc() {
    WOp op;
    op.call("version", "inc", cls_version_inc_op());
    return op;
  }
  static WOp write_op(uint64_t off, const string& data) {
    WOp op;
    op.write(off, bl(data));
    return op;
  }
};

/// A value as an object class encodes it
template <typename... T>
string encoded(const T&... t)
{
  using ceph::encode;
  bufferlist b;
  (encode(t, b), ...);
  return b.to_str();
}

} // anonymous namespace

TEST_F(ClientOpsModel, WritesInTheOrderOfTheirVersions)
{
  write(0, "aaaa", 2);
  write(2, "bbbb", 1).client = 1;
  read("aaaabb", 2);
  auto w = check();
  ASSERT_TRUE(w) << explained;
  EXPECT_EQ(2u, w->version);
  EXPECT_EQ(6u, w->head.size);
}

TEST_F(ClientOpsModel, OrderOfAClientsWrites)
{
  // Both in flight, but from one client: they stay in the order it sent them
  write(0, "aaaa", 2);
  write(2, "bbbb", 1);
  EXPECT_FALSE(check());
}

TEST_F(ClientOpsModel, LostWrite)
{
  write(0, "aaaa", 1);
  write(0, "bbbb", 2);
  read("aaaa", 2);
  EXPECT_FALSE(check());
}

TEST_F(ClientOpsModel, StaleRead)
{
  auto& first = write(0, "aaaa", 1);
  first.end = 10;
  burst.reserve(10);
  auto& second = write(0, "bbbb", 2);
  second.start = 11;
  second.end = 20;
  auto& stale = read("aaaa", 1);
  stale.start = 21;
  EXPECT_FALSE(check());
  // It is fine as long as the second write has not been answered
  burst.back().start = 15;
  EXPECT_TRUE(check()) << explained;
}

TEST_F(ClientOpsModel, OrderOfWritesThatDidNotOverlap)
{
  burst.reserve(10);
  auto& first = write(0, "aaaa", 2);
  first.end = 10;
  auto& second = write(0, "bbbb", 1);
  second.client = 1;
  EXPECT_TRUE(check()) << explained;
  second.start = 11;
  EXPECT_FALSE(check());
}

TEST_F(ClientOpsModel, SameVersionTwice)
{
  write(0, "aaaa", 1);
  write(0, "bbbb", 1);
  EXPECT_FALSE(check());
}

TEST_F(ClientOpsModel, ReadSeesAllOfAVectorOrNothing)
{
  WOp op;
  op.write(0, bl("aaaa"));
  op.setxattr("key", bl("value"));
  add(op, 0, 1, true);
  ROp both;
  both.getxattr("key", nullptr, nullptr);
  both.read(0, 4, nullptr, nullptr);
  auto& r = add(both, 0, 1, false);
  r.outs[0] = bl("value");
  r.outs[1] = bl("aaaa");
  EXPECT_TRUE(check()) << explained;
  burst.back().outs[1] = bl("");
  EXPECT_FALSE(check());
}

TEST_F(ClientOpsModel, FailedGuardChangesNothing)
{
  WOp make;
  make.write(0, bl("aaaa"));
  apply(make);
  WOp op;
  op.assert_version(7);
  op.write(0, bl("bbbb"));
  auto& r = add(op, -EOVERFLOW, 1, true);
  r.rvals[0] = -EOVERFLOW;
  read("aaaa", 1);
  auto w = check();
  ASSERT_TRUE(w) << explained;
  EXPECT_EQ(1u, w->version);
  burst.back().outs[0] = bl("bbbb");
  EXPECT_FALSE(check());
}

TEST_F(ClientOpsModel, ReplyToAResentWrite)
{
  // The first reply was lost. The second comes from the log: without output.
  WOp op;
  op.write(0, bl("aaaa"));
  add(op, 0, 1, true);
  remove(0, 2);
  read_enoent();
  auto w = check();
  ASSERT_TRUE(w) << explained;
  EXPECT_FALSE(w->head.visible());
}

TEST_F(ClientOpsModel, DeleteOfNothing)
{
  remove(-ENOENT, 0).rvals[0] = -ENOENT;
  auto w = check();
  ASSERT_TRUE(w) << explained;
  EXPECT_FALSE(w->head.exists);
  burst.back().rc = 0;
  EXPECT_FALSE(check());
}

TEST_F(ClientOpsModel, WriteOfABlocklistedClient)
{
  // May or may not have come through; what others read tells
  write(0, "aaaa", 1);
  auto& fenced = write(0, "bbbb", 0);
  fenced.client = 1;
  fenced.unknown = true;
  fenced.rc = -EBLOCKLISTED;
  read("bbbb", 2);
  EXPECT_TRUE(check()) << explained;
  burst.back().outs[0] = bl("aaaa");
  burst.back().version = 1;
  EXPECT_TRUE(check()) << explained;
  burst.back().outs[0] = bl("bbaa");
  EXPECT_FALSE(check());
}

TEST_F(ClientOpsModel, OldTruncateSeq)
{
  WOp make;
  make.write(0, bl("aaaaaaaa"));
  make.truncated(5, 8);
  apply(make);
  // Sent before the truncation, and arrives late: nothing past the end
  WOp late;
  late.write(6, bl("bbbb"));
  late.truncated(4, 100);
  apply(late);
  EXPECT_EQ("aaaaaabb", head());
  // Sent after a truncation that the object has not seen
  WOp next;
  next.write(5, bl("c"));
  next.truncated(6, 2);
  apply(next);
  EXPECT_EQ(string("aa\0\0\0c", 6), head());
}

TEST_F(ClientOpsModel, ReadOfATruncatedFile)
{
  WOp make;
  make.write(0, bl("aaaaaaaa"));
  make.truncated(4, 100);
  apply(make);
  ROp op;
  op.read(0, 100, nullptr, nullptr);
  op.truncated(5, 3);
  auto& r = add(op, 0, 1, false);
  r.outs[0] = bl("aaa");
  EXPECT_TRUE(check()) << explained;
  r.outs[0] = bl("aaaaaaaa");
  EXPECT_FALSE(check());
}

TEST_F(ClientOpsModel, CloneAndRollback)
{
  WOp make;
  make.write(0, bl("aaaa"));
  make.setxattr("key", bl("old"));
  apply(make, SnapContext(1, {1}));
  WOp change;
  change.write(0, bl("bb"));
  change.setxattr("key", bl("new"));
  apply(change, SnapContext(2, {2, 1}));
  EXPECT_EQ("bbaa", head());
  auto at = base.at_snap(2);
  ASSERT_TRUE(at);
  EXPECT_EQ("aaaa", at->data.read(0, at->size).to_str());
  WOp back;
  back.selfmanaged_snap_rollback(2);
  apply(back, SnapContext(2, {2, 1}));
  EXPECT_EQ("aaaa", head());
  EXPECT_EQ("old", base.head.xattrs->find("key")->second->bl.to_str());
}

TEST_F(ClientOpsModel, OmapInOneVector)
{
  WOp op;
  op.omap_set({{"a", bl("1")}, {"b", bl("2")}});
  op.omap_clear();
  op.omap_set({{"c", bl("3")}, {"d", bl("4")}});
  op.omap_rm_keys({"c"});
  op.omap_set_header(bl("header"));
  apply(op);
  ASSERT_EQ(1u, base.head.omap->size());
  EXPECT_EQ("d", base.head.omap->begin()->first);
  EXPECT_EQ("header", base.head.omap_header->bl.to_str());
}

TEST_F(ClientOpsModel, WhiteoutUntilItsClonesAreTrimmed)
{
  WOp make;
  make.write(0, bl("aaaa"));
  apply(make);
  WOp change;
  change.write(0, bl("bb"));
  apply(change, SnapContext(2, {2}));
  base.remove_snap(2);
  WOp del;
  del.remove();
  apply(del, SnapContext(2, {}));
  ASSERT_TRUE(base.head.whiteout);
  // changes nothing; the version is of the mark, or 0 when it is gone
  WOp zero;
  zero.zero(0, 10);
  add(zero, 0, base.version, true);
  EXPECT_TRUE(check()) << explained;
  burst.back().version = 0;
  EXPECT_TRUE(check()) << explained;
  burst.back().version = base.version - 1;
  EXPECT_FALSE(check());
}

TEST_F(ClientOpsModel, TwoWritesOfWhichOneChangesNothing)
{
  // The first that drops the reference changes the object, and the other does
  // not. Their versions are the same, so they do not tell which was first.
  WOp make;
  make.create(false);
  apply(make);
  for (auto tag : {"one", "two"}) {
    WOp get;                    // a method sees the xattrs from before the op
    cls_refcount_get(get, tag);
    apply(get);
  }
  for (int i = 0; i < 2; ++i) {
    WOp op;
    cls_refcount_put(op, "one");
    auto& r = add(op, 0, base.version + 1, true);
    r.client = i;
    r.env.mtime = utime_t(100 + i, 0);
  }
  auto w = check();
  ASSERT_TRUE(w) << explained;
  ObjContent real;
  real.version = base.version + 1;
  for (auto& [name, value] : *w->head.xattrs) {
    real.xattrs[name] = value->bl;
  }
  for (int i = 0; i < 2; ++i) {
    Obj model = w->head;
    real.mtime = utime_t(100 + i, 0);
    Learned learned;
    EXPECT_EQ("", compare(model, real, {}, {}, learned));
    adopt(model, real, {});
    EXPECT_EQ(real.mtime, model.mtime);
  }
  real.mtime = utime_t(99, 0);
  Learned learned;
  EXPECT_NE("", compare(w->head, real, {}, {}, learned));
}

/// A copy has the version of its source. That can be lower than what the
/// object had before, and does not say when the copy was made.
TEST_F(ClientOpsModel, CopyAmongWrites)
{
  burst.reserve(10);
  write(0, "before", 5);
  copy("copied", 3);
  read("copied", 3).client = 2;
  read("before", 5).client = 3;
  auto w = check();
  ASSERT_TRUE(w) << explained;
  EXPECT_EQ(5u, w->version);
  EXPECT_EQ(3u, w->head.user_version);
  EXPECT_EQ(0u, w->head.truncate_seq);

  auto& late = write(0, "after!", 6);
  late.client = 4;
  after(late, burst[1]);
  w = check();
  ASSERT_TRUE(w) << explained;
  EXPECT_EQ("after!", w->head.data.read(0, 6).to_str());

  // the copy came after that: so nobody could see what it replaced
  after(burst[1], late);
  late.start = 1;
  late.end = 1000;
  after(read("after!", 6), burst[1]);
  EXPECT_FALSE(check());
}

/// Both orders explain the replies. What is there at the end tells which it was
TEST_F(ClientOpsModel, CopyOrWriteFirst)
{
  burst.reserve(10);
  auto& copied = copy("copied", 3);
  auto& other = write(0, "WR", 5);

  auto either = [&] {
    Checker checker(base, burst);
    for (string all : {"copied", "WRpied"}) {
      auto w = checker.check([&] (const World& w) {
        return w.head.data.read(0, 6).to_str() == all ? "" : "not that";
      });
      ASSERT_TRUE(w) << all;
      EXPECT_TRUE(checker.open());
    }
    EXPECT_FALSE(checker.check([] (const World&) { return "neither"; }));
  };
  either();

  // A client may have held back the first one until its pool had space again
  copied.client = other.client;
  other.start = copied.start + 1;
  other.passes_full = true;
  either();
  Checker checker(base, burst);
  ASSERT_TRUE(checker.check());
  EXPECT_FALSE(checker.only_when_full);
  auto last = checker.check([] (const World& w) {
    return w.head.data.read(0, 6).to_str() == "copied" ? "" : "not that";
  });
  ASSERT_TRUE(last);
  EXPECT_TRUE(checker.only_when_full);
  other.passes_full = false;
  Checker in_order(base, burst);
  EXPECT_TRUE(in_order.check());
  EXPECT_FALSE(in_order.open());

  after(other, copied);
  Checker one_way(base, burst);
  auto w = one_way.check();
  ASSERT_TRUE(w);
  EXPECT_FALSE(one_way.open());
  EXPECT_EQ("WRpied", w->head.data.read(0, 6).to_str());
}

/// An op that changes nothing has the version of the object. After a copy that
/// is lower than those of the writes before the copy.
TEST_F(ClientOpsModel, NothingToDoAfterACopy)
{
  burst.reserve(10);
  base.version = 9;
  auto& first = write(0, "first", 12);
  auto& copied = copy("copied", 3);
  WOp op;
  op.zero(100, 10);
  auto& nothing = add(op, 0, 3, true);
  auto& last = write(0, "LA", 14);
  after(copied, first);
  after(nothing, copied);
  after(last, nothing);
  auto w = check();
  ASSERT_TRUE(w) << explained;
  EXPECT_EQ("LApied", w->head.data.read(0, 6).to_str());

  // The same when only their client puts the writes in order
  for (size_t i = 0; i < burst.size(); ++i) {
    burst[i].start = i + 1;
    burst[i].end = 1000;
  }
  EXPECT_TRUE(check()) << explained;
  copied.version = nothing.version = 10;
  EXPECT_TRUE(check()) << explained;
  nothing.version = 11;
  EXPECT_FALSE(check());
}

TEST_F(ClientOpsModel, NothingToDoAfterACopyAndABlocklistedClient)
{
  burst.reserve(10);
  auto& fenced = write(0, "fenced", 0);
  fenced.client = 5;
  fenced.unknown = true;
  fenced.rc = -EBLOCKLISTED;
  auto& seen = read("fenced", 15);
  auto& copied = copy("copied", 12);
  WOp op;
  op.zero(100, 10);
  auto& nothing = add(op, 0, 12, true);
  after(copied, seen);
  after(nothing, seen);
  auto w = check();
  ASSERT_TRUE(w) << explained;
  EXPECT_EQ("copied", w->head.data.read(0, 6).to_str());
}

/// The version in the ENOENT is that of the PG. The one of the copy is of
/// another PG, and does not say where this one was.
TEST_F(ClientOpsModel, DeleteOfNothingAndACopy)
{
  base.version = 57;
  burst.reserve(10);
  remove(-ENOENT, 90).rvals[0] = -ENOENT;
  auto& copied = copy("copied", 80);
  auto w = check();
  ASSERT_TRUE(w) << explained;
  EXPECT_EQ("copied", w->head.data.read(0, 6).to_str());
  EXPECT_EQ(80u, w->version);

  // The PG was at v80 at least once the copy was there
  burst[0].version = 70;
  EXPECT_TRUE(check()) << explained;
  burst[0].version = 90;
  after(burst[0], copied);
  EXPECT_FALSE(check());

  // A write does say where the PG was
  burst.clear();
  remove(-ENOENT, 90).rvals[0] = -ENOENT;
  write(0, "aaaa", 80);
  EXPECT_FALSE(check());
}

/// Each op overlaps the next ones, so the object is not idle for long. A copy
/// could go anywhere, as its version does not say when it was made.
TEST_F(ClientOpsModel, ManyCopiesInALongBurst)
{
  constexpr int n = 40;
  burst.reserve(n);
  string data = "........";
  uint64_t version = 0;
  for (int i = 0; i < n; ++i) {
    Record *r;
    if (i % 4 == 3) {
      r = &read(data, version);
    } else if (i % 4 == 0) {
      const string two = std::to_string(10 + i);
      version = 1000 + i;
      r = &write(i % 7, two, version);
      data.replace(i % 7, 2, two);
    } else {
      version = 10 + i / 8;
      data = "copy" + std::to_string(1000 + i / 8);
      r = &copy(data, version);
    }
    r->client = i % 5;
    r->start = 10 * i + 1;
    r->end = 10 * i + 45;
  }
  auto w = check();
  ASSERT_TRUE(w) << explained;
  EXPECT_EQ(data, w->head.data.read(0, 8).to_str());

  // When there are too many orders to try, nobody knows
  Checker impatient(base, burst);
  impatient.patience = 20;
  EXPECT_FALSE(impatient.check());
  EXPECT_TRUE(impatient.undecided());

  burst[3].outs[0] = bl("nonsense");
  Checker wrong(base, burst);
  EXPECT_FALSE(wrong.check());
  EXPECT_FALSE(wrong.undecided());
  EXPECT_NE(string::npos, wrong.explain().find("first difference")) << wrong.explain();
}

/// While the pool is full its client holds back the writes that do not say that
/// they may run then
TEST_F(ClientOpsModel, WritesThatAFullPoolHoldsBack)
{
  base.version = 99;
  write(0, "aaaa", 101);
  remove(0, 100).passes_full = true;
  base.head.exists = true;
  auto w = check();
  ASSERT_TRUE(w) << explained;
  EXPECT_EQ("aaaa", w->head.data.read(0, 4).to_str());
  EXPECT_TRUE(only_when_full);
  std::swap(burst[0].version, burst[1].version);
  EXPECT_TRUE(check());
  EXPECT_FALSE(only_when_full);
  std::swap(burst[0].version, burst[1].version);
  burst[1].passes_full = false;
  EXPECT_FALSE(check());
  // The one that passes was sent first: nothing holds it back
  burst[0].passes_full = true;
  EXPECT_FALSE(check());
  burst[0].passes_full = burst[1].passes_full = true;
  EXPECT_FALSE(check());

  // It holds back a read that waits for writes, too
  burst.clear();
  read_enoent().rwordered = true;
  remove(0, 100);
  EXPECT_FALSE(check());
  burst[1].passes_full = true;
  EXPECT_TRUE(check()) << explained;

  // and those of a client that is blocklisted after that
  burst.clear();
  write(0, "aaaa", 0);
  write(0, "bbbb", 0);
  for (auto& r : burst) {
    r.unknown = true;
    r.rc = -EBLOCKLISTED;
  }
  read("bbbb", 100).client = 1;
  read("aaaa", 101).client = 1;
  EXPECT_FALSE(check());
  burst[1].passes_full = true;
  EXPECT_TRUE(check()) << explained;
}

TEST_F(ClientOpsModel, OrderedReadsAndTheWritesOfTheirClient)
{
  // All in flight at the same time
  write(0, "aaaa", 1);
  read("aaaa", 1).rwordered = true;
  write(0, "bbbb", 2);
  EXPECT_TRUE(check()) << explained;
  // It must not see the write that was sent after it
  burst[1].outs[0] = bl("bbbb");
  burst[1].version = 2;
  EXPECT_FALSE(check());
  EXPECT_NE(string::npos, explained.find("saw v2, but when it ran the object was not yet beyond"))
    << explained;
  burst[1].ran_again = true;           // its first reply was lost
  EXPECT_TRUE(check()) << explained;
  burst[1].ran_again = false;
  burst[1].rwordered = false;
  EXPECT_TRUE(check()) << explained;
  // nor miss the one that was sent before it
  burst.clear();
  write(0, "aaaa", 1);
  write(0, "bbbb", 2);
  read("aaaa", 1);
  EXPECT_TRUE(check()) << explained;
  burst[2].rwordered = true;
  EXPECT_FALSE(check());
  burst[2].ran_again = true;
  EXPECT_FALSE(check());
  burst[2].client = 1;
  EXPECT_TRUE(check()) << explained;
}

// A clone has a lock of its own, so a read of it does not wait for the writes of
// the head
TEST_F(ClientOpsModel, OrderedReadAtASnapshotAndTheWritesOfItsClient)
{
  WOp first, second;
  first.write(0, bl("aaaa"));
  second.write(0, bl("bbbb"));
  apply(first);
  apply(second, SnapContext(5, {5}));
  ASSERT_EQ(1u, base.clones.size());
  // The write that was sent before the read takes effect after a write of another
  // client, and that one was sent after the reply to the read
  auto overtakes = [&] (snapid_t snap, const string& data, uint64_t version) {
    burst.clear();
    burst.reserve(3);
    write(0, "cccc", 4);
    auto& r = read(data, version);
    r.rwordered = true;
    r.env.snap = snap;
    r.end = r.start + 1;
    auto& other = write(0, "dddd", 3);
    other.client = 1;
    after(other, r);
    return check().has_value();
  };
  EXPECT_TRUE(overtakes(5, "aaaa", 1)) << explained;
  // It still has to get the right data
  EXPECT_FALSE(overtakes(5, "bbbb", 2));
  // A read of the head waits for the writes before it
  EXPECT_FALSE(overtakes(CEPH_NOSNAP, "bbbb", 2));
  EXPECT_NE(string::npos, explained.find("(stale read)")) << explained;
}

TEST_F(ClientOpsModel, FailedGuardOfAWriteSawTheVersionInItsReply)
{
  write(0, "aaaa", 1);
  write(0, "bbbb", 2);
  WOp op;
  op.cmpext(0, bl("bbbb"), nullptr);
  op.write(0, bl("cccc"));
  auto& r = add(op, -4095, 1, true);
  r.client = 1;
  r.rvals[0] = -4095;
  EXPECT_TRUE(check()) << explained;
  // That it was judged on version 1 would explain it, but it was not
  r.version = 2;
  EXPECT_FALSE(check());
  // The reply to a resent one does not say
  r.version = 0;
  EXPECT_TRUE(check()) << explained;
}

TEST_F(ClientOpsModel, OneVersionForAWriteOfABlocklistedClient)
{
  write(0, "aaaa", 10);
  auto& fenced = write(0, "bbbb", 0);
  fenced.client = 1;
  fenced.unknown = true;
  fenced.rc = -EBLOCKLISTED;
  read("bbbb", 12);
  read("bbbb", 12);
  auto w = check();
  ASSERT_TRUE(w) << explained;
  EXPECT_EQ(12u, w->head.user_version);
  // Seen with two versions, it was applied twice
  burst.back().version = 15;
  EXPECT_FALSE(check());
}

TEST_F(ClientOpsModel, NothingToDoAfterAWriteOfABlocklistedClient)
{
  // A standby removes what follows the end of a journal. There is nothing, so
  // the version is that of the last write of the MDS that was fenced.
  write(0, "aaaa", 10);
  auto& fenced = write(4, "bbbb", 0);
  fenced.client = 1;
  fenced.unknown = true;
  fenced.rc = -EBLOCKLISTED;
  WOp zero;
  zero.zero(8, 100);
  add(zero, 0, 12, true);
  auto w = check();
  ASSERT_TRUE(w) << explained;
  EXPECT_EQ(12u, w->head.user_version);
  EXPECT_EQ(8u, w->head.size);
  // This write does change something, so that is not the version it saw
  WOp other;
  other.write(0, bl("cccc"));
  add(other, 0, 12, true);
  w = check();
  EXPECT_FALSE(w);
}

TEST_F(ClientOpsModel, TmapUpdate)
{
  auto update = [&] (std::initializer_list<std::pair<char, string>> commands) {
    bufferlist cmd;
    for (auto& [command, key] : commands) {
      encode(__u8(command), cmd);
      encode(key, cmd);
      if (command == CEPH_OSD_TMAP_SET) {
        encode(bl("v" + key), cmd);
      }
    }
    WOp op;
    op.tmap_update(cmd);
    return op;
  };
  auto expect_entries = [&] (const std::map<string, bufferlist>& entries) {
    bufferlist data;
    encode(bufferlist(), data);
    encode(entries, data);
    EXPECT_EQ(data.to_str(), head());
  };
  auto set = update({{CEPH_OSD_TMAP_SET, "b"}});
  apply(set);
  expect_entries({{"b", bl("vb")}});
  auto rename = update({{CEPH_OSD_TMAP_SET, "c"}, {CEPH_OSD_TMAP_RM, "b"}});
  apply(rename);
  expect_entries({{"c", bl("vc")}});
  // A key that is not there: nothing changes
  auto wrong = update({{CEPH_OSD_TMAP_SET, "a"}, {CEPH_OSD_TMAP_RM, "x"}});
  add(wrong, -ENOENT, 0, true).rvals[0] = -ENOENT;
  EXPECT_TRUE(check()) << explained;
  expect_entries({{"c", bl("vc")}});
}

TEST_F(ClientOpsModel, NoSpaceOnlyForWhatNeedsSome)
{
  WOp make;
  make.write(0, bl("aaaa"));
  apply(make);
  write(2, "bbbb", 0).rc = -ENOSPC;
  EXPECT_FALSE(check());
  burst.back().full_try = true;
  EXPECT_TRUE(check()) << explained;
  burst.clear();
  write(0, "bb", 0).rc = -ENOSPC;
  burst.back().full_try = true;
  EXPECT_FALSE(check());
  burst.clear();
  remove(-ENOSPC, 0).full_try = true;
  EXPECT_FALSE(check());
}

TEST_F(ClientOpsModel, NoSpaceForAWriteThatWasSentAgain)
{
  WOp make;
  make.write(0, bl("aaaa"));
  apply(make);
  // All of them pass a full pool. The PG log does not have the one that was
  // refused, so it ran again after the next one, when there was space.
  write(4, "bbbb", 3);
  WOp set;
  set.setxattr("a", bl("x"));
  add(set, 0, 2, true);
  for (auto& r : burst) {
    r.full_try = r.passes_full = true;
  }
  EXPECT_FALSE(check());
  burst[0].ran_again = true;
  auto w = check();
  ASSERT_TRUE(w) << explained;
  EXPECT_EQ("aaaabbbb", w->head.data.read(0, 8).to_str());
  EXPECT_TRUE(only_when_full);
  // Not after one that was sent once it had been answered
  const auto start = burst[1].start;
  after(burst[1], burst[0]);
  EXPECT_FALSE(check());
  burst[1].start = start;
  burst[1].end = 1000;
  // Refused again: then it can have been before the next one
  burst[0].rc = -EDQUOT;
  burst[0].version = 0;
  EXPECT_TRUE(check()) << explained;
  EXPECT_FALSE(only_when_full);
  Checker checker(base, burst);
  EXPECT_TRUE(checker.check());
  EXPECT_EQ(vector{0}, checker.no_space);
}

/// Nor may a write come later than its client sent it if a full pool had no
/// reason to refuse it before
TEST_F(ClientOpsModel, WritesOfAClientThatNeedNoSpaceStayInOrder)
{
  WOp make;
  make.write(0, bl("aaaa"));
  make.setxattr("a", bl("first"));
  apply(make);
  auto set = [&] (const string& value, uint64_t version) -> Record& {
    WOp op;
    op.setxattr("a", bl(value));
    return add(op, 0, version, true);
  };
  auto all_sent_again = [&] {
    for (auto& r : burst) {
      r.full_try = r.passes_full = r.ran_again = true;
    }
  };
  // In the wrong order. Or the first one was applied twice: if it was version 2
  // before, there is no reply that says so.
  for (uint64_t version : {3, 4}) {
    burst.clear();
    set("x", version);
    set("y", version - 1);
    all_sent_again();
    EXPECT_FALSE(check());
    EXPECT_NE(string::npos, explained.find("took effect after a later write")) << explained;
  }
  // The same with one that makes the object smaller, and with a delete
  for (bool remove : {false, true}) {
    burst.clear();
    WOp op;
    if (remove) {
      op.remove();
    } else {
      op.truncate(1);
    }
    add(op, 0, 3, true);
    set("y", 2);
    all_sent_again();
    EXPECT_FALSE(check());
  }
  // It needs no space where it came first, though it does after a later one
  burst.clear();
  write(2, "bb", 4);
  WOp shorter;
  shorter.truncate(1);
  add(shorter, 0, 3, true);
  all_sent_again();
  EXPECT_FALSE(check());
  // A write of another client came first, and then it did
  burst.insert(burst.begin(), burst[1]);
  burst[0].client = 1;
  burst[0].version = 2;
  burst[2].version = 3;
  burst[2].ops = burst[0].ops;
  burst[2].ops[0].op.extent.offset = 0;
  EXPECT_TRUE(check()) << explained;
  EXPECT_TRUE(only_when_full);
  // but not if that client sent its write later
  burst[0].start = 500;
  burst[2].end = 400;
  EXPECT_FALSE(check());
  // The one that made the object needed space
  start_from_nothing();
  set("x", 3);
  WOp create;
  create.create(false);
  add(create, 0, 2, true);
  all_sent_again();
  EXPECT_TRUE(check()) << explained;
  // but there was an object before it was sent
  start_from_nothing();
  add(create, 0, 1, true).client = 1;
  set("x", 3);
  set("y", 2);
  all_sent_again();
  EXPECT_TRUE(check()) << explained;
  burst[0].start = 1;
  burst[0].end = 2;
  burst[1].start = 3;
  burst[2].start = 4;
  EXPECT_FALSE(check());
}

/// What failed or only read is as late as its client sent it, too
TEST_F(ClientOpsModel, OthersBehindAWriteThatWasSentAgain)
{
  WOp make;
  make.write(0, bl("aaaa"));
  make.setxattr("a", bl("first"));
  apply(make);
  // A read that waits for writes did not see the one that was sent before it
  auto read_after = [&] (WOp& op) {
    burst.clear();
    add(op, 0, 2, true);
    read("aaaa", 1).rwordered = true;
    for (auto& r : burst) {
      r.full_try = r.passes_full = true;
    }
    burst[0].ran_again = true;
    return check().has_value();
  };
  WOp grow, set;
  grow.write(4, bl("bbbb"));
  set.setxattr("a", bl("x"));
  EXPECT_TRUE(read_after(grow)) << explained;
  EXPECT_TRUE(only_when_full);
  EXPECT_FALSE(read_after(set));
  // A guard that failed because of a write that was sent after it
  auto fail_after = [&] (WOp& op) {
    burst.clear();
    op.cmpxattr("a", LIBRADOS_CMPXATTR_OP_EQ, bl("first"));
    auto& guarded = add(op, -ECANCELED, 2, true);
    guarded.rvals[1] = -ECANCELED;
    add(set, 0, 2, true);
    for (auto& r : burst) {
      r.full_try = r.passes_full = r.ran_again = true;
    }
    return check().has_value();
  };
  EXPECT_TRUE(fail_after(grow)) << explained;
  EXPECT_TRUE(only_when_full);
  WOp same_size;
  same_size.write(0, bl("bbbb"));
  EXPECT_FALSE(fail_after(same_size));
  // Neither of the two made a version: a guard that failed after the write of
  // another client, and then a read or one more guard
  auto guarded = [&] (const string& wanted, uint64_t off, uint64_t version) {
    WOp op;
    op.cmpxattr("a", LIBRADOS_CMPXATTR_OP_EQ, bl(wanted));
    op.write(off, bl("bbbb"));
    add(op, -ECANCELED, version, true).rvals[0] = -ECANCELED;
  };
  for (bool read_next : {false, true}) {
    for (bool full : {false, true}) {
      auto fits = [&] (const string& wanted, uint64_t off, uint64_t version, uint64_t next) {
        burst.clear();
        add(set, 0, 2, true).client = 1;
        guarded(wanted, off, version);
        if (read_next) {
          read("aaaa", next).rwordered = true;
        } else {
          guarded("none", 0, next);
        }
        if (full) {
          // that the pool was full is the only reason for the order of these
          write(8, "cccc", 4).client = 2;
          add(set, 0, 3, true).client = 2;
        }
        for (auto& r : burst) {
          r.full_try = r.passes_full = r.ran_again = true;
        }
        return check().has_value();
      };
      EXPECT_TRUE(fits("first", 0, 2, 2)) << explained;
      EXPECT_EQ(full, only_when_full);
      EXPECT_TRUE(fits("none", 0, 1, 1)) << explained;
      EXPECT_EQ(full, only_when_full);
      EXPECT_FALSE(fits("first", 0, 2, 1));
      // This one would have made the object larger
      EXPECT_TRUE(fits("first", 4, 2, 1)) << explained;
      EXPECT_TRUE(only_when_full);
    }
  }
}

/// The OSD logs that a copy failed. So one that is sent again does not run after
/// later writes of its client either.
TEST_F(ClientOpsModel, CopyBeforeALaterWrite)
{
  burst.reserve(10);
  write(0, "aaaa", 5).client = 2;
  copy("copied", 3);
  auto& later = write(0, "WR", 6);
  later.client = 1;
  auto& seen = read("copied", 3);
  seen.client = 3;
  after(seen, later);
  EXPECT_FALSE(check());
  EXPECT_NE(string::npos, explained.find("stale read")) << explained;
}

/// The op of a copy that failed has the error as its result, too
TEST_F(ClientOpsModel, ResultOfAFailedCopy)
{
  auto& copied = copy("gone", 0);
  copied.rc = -ENOENT;
  copied.env.source = [] (const string&, snapid_t) { return nullptr; };
  copied.rvals[0] = -EINPROGRESS;
  EXPECT_FALSE(check());
  EXPECT_NE(string::npos, explained.find("op 0 returned")) << explained;
  copied.rvals[0] = -ENOENT;
  EXPECT_TRUE(check()) << explained;
}

/// When there are too many orders to say that the pool was full, nobody knows
TEST_F(ClientOpsModel, UndecidedWhetherThePoolWasFull)
{
  // Copies that can have been made in any order, a write, and a read that waited
  // for it but does not see it
  constexpr int n = 5;
  burst.reserve(n + 2);
  for (int i = 0; i < n; ++i) {
    copy("copy" + std::to_string(i), 10 + i).client = i + 1;
  }
  write(0, "aaaa", 100);
  auto& ordered = read_enoent();
  ordered.rwordered = ordered.passes_full = true;
  EXPECT_TRUE(check()) << explained;
  EXPECT_TRUE(only_when_full);
  Checker checker(base, burst);
  checker.patience = 100;
  EXPECT_TRUE(checker.check());
  EXPECT_TRUE(checker.order_undecided);
  EXPECT_FALSE(checker.only_when_full);
  EXPECT_FALSE(checker.undecided());
  EXPECT_NE(string::npos, checker.explain_in_order().find("test")) << checker.explain_in_order();
  // It is not in doubt if the versions say that the order was another one
  burst.clear();
  write(4, "bbbb", 3).ran_again = true;
  write(0, "aaaa", 2);
  for (auto& r : burst) {
    r.full_try = r.passes_full = true;
  }
  for (int patience : {1, 100}) {
    Checker inverted(base, burst);
    inverted.patience = patience;
    EXPECT_EQ(patience == 100, inverted.check().has_value());
    EXPECT_EQ(patience == 1, inverted.undecided());
    EXPECT_TRUE(inverted.only_when_full);
    EXPECT_FALSE(inverted.order_undecided);
    EXPECT_NE(string::npos, inverted.explain_in_order().find("took effect after a later write"));
  }
}

TEST_F(ClientOpsModel, EnoentHasTheVersionOfThePG)
{
  write(0, "aaaa", 5);
  remove(0, 7);
  read_enoent().version = 8;    // of another object, meanwhile
  EXPECT_TRUE(check()) << explained;
  burst.back().version = 6;     // it was still there
  EXPECT_FALSE(check());
}

TEST_F(ClientOpsUnknowns, OmapUpdates)
{
  pg_version = base.version = osd.version = 40;
  auto first = log_add(begin, {"one", "two"});
  auto second = log_add(begin + 1s, {"three"});
  run(first, {0ms, 10ms, 5ms});
  const auto before = content();
  errors = 7;
  run(second, {20ms, 30ms, 25ms});
  const auto real = content();
  ASSERT_EQ(3u, real.omap.size());
  EXPECT_EQ("", wrong());

  // The omap update of the second one got lost
  auto bad = real;
  bad.omap = before.omap;
  EXPECT_NE("", wrong(bad));
  // only that of the header
  bad = real;
  bad.omap_header = before.omap_header;
  EXPECT_NE("", wrong(bad));
  // A key has the value of another
  bad = real;
  std::swap(bad.omap.begin()->second, std::next(bad.omap.begin())->second);
  EXPECT_NE("", wrong(bad));
  // or the version of one that never was
  bad = real;
  auto last = bad.omap.extract(std::prev(bad.omap.end()));
  const auto dot = last.key().rfind('.');
  last.key().replace(dot - 2, 2, "30");
  bad.omap.insert(std::move(last));
  EXPECT_NE("", wrong(bad));
}

TEST_F(ClientOpsUnknowns, KeysOfSeveralOpsWithOneTime)
{
  // All with the time of the header, and versions that become a digit longer
  pg_version = base.version = osd.version = 90;
  int n = 0;
  for (int errors_before : {8, 3, 1, 2, 1}) {
    errors = errors_before;
    vector<string> names;
    for (int i = 0; i < 12 + errors_before; ++i) {
      names.push_back("name" + std::to_string(n++));
    }
    auto op = log_add(begin, names);
    run(op, {n * 1ms, n * 1ms + 500ms, n * 1ms + 100ms}, errors_before);
  }
  const auto real = content();
  ASSERT_EQ(size_t(n), real.omap.size());
  EXPECT_EQ("", wrong());
  next_burst();
  for (auto& [k, v] : real.omap) {
    ASSERT_TRUE(base.head.omap->count(k));
    EXPECT_TRUE(base.head.omap->find(k)->second->bl.contents_equal(v));
  }
}

TEST_F(ClientOpsUnknowns, ListOfEntriesThatWereRaisedToOneTime)
{
  // The second op has an earlier time than the first, so its entries get that of
  // the first. Then the order is that of the versions of the PG, as strings.
  vector<string> names;
  for (int i = 0; i < 23; ++i) {
    names.push_back("name" + std::to_string(i));
  }
  cls::log::ops::list_op list;
  list.from_time = begin - 1h;
  list.to_time = begin + 1h;
  ROp op;
  op.call("log", "list", list);
  ROp info;
  info.call("log", "info", cls::log::ops::info_op());

  auto check = [&] (uint64_t first, uint64_t second, bool many_first, uint64_t errors_before,
                    bool with_info) {
    SCOPED_TRACE(fmt::format("versions {} and {}, many first {}, {} errors, info {}", first,
                             second, many_first, errors_before, with_info));
    auto one = log_add(begin + 1s, many_first ? names : vector<string>{"single"});
    auto two = log_add(begin, many_first ? vector<string>{"single"} : names);
    start_with({});
    pg_version = first;
    run(one, {0ms, 10ms, 5ms});
    pg_version = second;        // of a write to another object
    errors = errors_before;     // the model does not know that it is lower for these
    run(two, {20ms, 30ms, 25ms}, 1);
    if (with_info) {
      // It tells the version of the one that has the last name, not of the other
      run(info, {40ms, 50ms, 45ms});
    }
    auto& r = run(op, {60ms, 70ms, 65ms});
    cls::log::ops::list_ret real;
    auto p = r.outs[0].cbegin();
    decode(real, p);
    ASSERT_EQ(24u, real.entries.size());
    const bool in_order = std::to_string(first) + "." < std::to_string(second) + ".";
    ASSERT_EQ(many_first != in_order, real.entries.front().name == "single");
    EXPECT_EQ("", wrong());

    auto listed = [&] (auto change) {
      auto bad = real;
      change(bad.entries);
      r.outs[0].clear();
      encode(bad, r.outs[0]);
      return wrong();
    };
    EXPECT_EQ("", listed([] (auto& e) {}));
    EXPECT_NE("", listed([] (auto& e) { e.erase(e.begin() + 7); }));
    EXPECT_NE("", listed([] (auto& e) { e.pop_back(); }));
    EXPECT_NE("", listed([] (auto& e) { e.push_back(e.back()); }));
    EXPECT_NE("", listed([] (auto& e) { e[7] = e[8]; }));
    EXPECT_NE("", listed([] (auto& e) { std::swap(e[7], e[8]); }));
    EXPECT_NE("", listed([] (auto& e) { std::swap(e.front(), e.back()); }));
    EXPECT_NE("", listed([] (auto& e) { std::swap(e[7].data, e[8].data); }));
    EXPECT_NE("", listed([] (auto& e) { e[7].name[0] ^= 1; }));
    EXPECT_NE("", listed([] (auto& e) { e[7].timestamp += 1us; }));
    EXPECT_NE("", listed([] (auto& e) { e[7].id.back() ^= 1; }));
  };
  for (uint64_t errors_before : {0, 2}) {
    for (bool many_first : {false, true}) {
      for (auto [first, second] : {std::pair(0, 1), std::pair(0, 4), std::pair(1, 2),
                                   std::pair(1, 10), std::pair(1, 100), std::pair(8, 9),
                                   std::pair(9, 10), std::pair(10, 100), std::pair(99, 100)}) {
        check(first, second, many_first, errors_before, false);
        check(first, second, many_first, errors_before, true);
      }
    }
  }
}

TEST_F(ClientOpsUnknowns, KnownVersionThatBeginsWithAGuessedOne)
{
  // All have one time. The last marker tells the version of the second op, and
  // none that of the first.
  cls::log::ops::list_op all;
  all.from_time = begin - 1h;
  all.to_time = begin + 1h;
  ROp info, list;
  info.call("log", "info", cls::log::ops::info_op());
  list.call("log", "list", all);
  for (auto [first, second] : {std::pair(1, 10), std::pair(1, 100), std::pair(10, 100),
                               std::pair(12, 120), std::pair(12, 1200)}) {
    for (uint64_t errors_before : {0, 2}) {
      SCOPED_TRACE(fmt::format("versions {} and {}, {} errors", first, second, errors_before));
      auto one = log_add(begin + 1s, {"first"});
      auto two = log_add(begin, {"second", "third"});
      start_with({});
      pg_version = first;
      run(one, {0ms, 10ms, 5ms});
      pg_version = second;
      errors = errors_before;
      run(two, {20ms, 30ms, 25ms}, 1);
      cls::log::ops::info_ret told;
      auto p = run(info, {40ms, 50ms, 45ms}).outs[0].cbegin();
      decode(told, p);

      // Nothing comes after that marker
      auto after_it = all;
      after_it.marker = told.header.max_marker;
      ROp rest;
      rest.call("log", "list", after_it);
      auto& r = run(rest, {60ms, 70ms, 65ms});
      cls::log::ops::list_ret real;
      p = r.outs[0].cbegin();
      decode(real, p);
      ASSERT_EQ(0u, real.entries.size());
      EXPECT_EQ("", wrong());
      const auto right = r.outs[0];
      real.entries.emplace_back(begin + 1s, "section", "first", bl("data of first"));
      r.outs[0].clear();
      encode(real, r.outs[0]);
      EXPECT_NE("", wrong());
      r.outs[0] = right;

      // A clone has the same keys
      auto write = write_op(0, "head");
      run(write, {80ms, 90ms, 85ms}, 0, SnapContext(5, {5}));
      auto& c = run(list, {100ms, 110ms, 105ms}, 0, {}, 5);
      p = c.outs[0].cbegin();
      decode(real, p);
      ASSERT_EQ(3u, real.entries.size());
      EXPECT_EQ("first", real.entries.front().name);
      EXPECT_EQ("", wrong(audit({5})));
      std::swap(real.entries.front(), real.entries.back());
      c.outs[0].clear();
      encode(real, c.outs[0]);
      EXPECT_NE("", wrong(audit({5})));
    }
  }
}

TEST_F(ClientOpsUnknowns, CounterNextToARandomTag)
{
  auto inc = version_inc();
  run(inc, {0ms, 10ms, 5ms});
  const auto before = content();
  run(inc, {20ms, 30ms, 25ms});
  EXPECT_EQ("", wrong());
  auto lost = content();
  lost.xattrs = before.xattrs;
  EXPECT_NE("", wrong(lost));
}

TEST_F(ClientOpsUnknowns, WhatAReadSawIsUsedByTheNextOp)
{
  auto inc = version_inc();
  run(inc, {0ms, 10ms, 5ms});
  ROp get;
  get.call("version", "read", bufferlist());
  auto& r = run(get, {20ms, 30ms, 25ms});
  cls_version_read_ret ret;
  auto p = r.outs[0].cbegin();
  decode(ret, p);
  cls_version_inc_op same_tag;
  same_tag.conds.emplace_back();
  same_tag.conds.back().ver = ret.objv;
  same_tag.conds.back().cond = VER_COND_EQ;
  WOp again;
  again.call("version", "inc", same_tag);
  EXPECT_EQ(0, run(again, {40ms, 50ms, 45ms}).rc);
  EXPECT_EQ("", wrong());
  // One that the object never had
  same_tag.conds.back().ver.tag[3] ^= 1;
  same_tag.conds.back().ver.ver++;
  WOp other;
  other.call("version", "inc", same_tag);
  auto& bad = run(other, {60ms, 70ms, 65ms});
  EXPECT_EQ(-ECANCELED, bad.rc);
  EXPECT_EQ("", wrong());
  bad.rc = bad.rvals[0] = 0;
  bad.version++;
  EXPECT_NE("", wrong());
}

TEST_F(ClientOpsUnknowns, OutputWithAKeyThatTheModelNamed)
{
  auto add = log_add(begin, {"one", "two"});
  errors = 3;
  run(add, {0ms, 10ms, 5ms});
  cls::log::ops::list_op list;
  list.from_time = begin - 1h;
  list.to_time = begin + 1h;
  list.max_entries = 1;
  ROp op;
  op.call("log", "list", list);
  run(op, {20ms, 30ms, 25ms});
  // The marker is a key
  cls::log::ops::list_ret ret;
  auto p = burst.back().outs[0].cbegin();
  decode(ret, p);
  list.marker = ret.marker;
  ROp more;
  more.call("log", "list", list);
  auto& last = run(more, {40ms, 50ms, 45ms});
  EXPECT_EQ("", wrong());
  p = last.outs[0].cbegin();
  decode(ret, p);
  ASSERT_EQ(1u, ret.entries.size());
  EXPECT_EQ("two", ret.entries.front().name);
  // The first page again
  last.outs[0] = burst[1].outs[0];
  EXPECT_NE("", wrong());
}

TEST_F(ClientOpsUnknowns, LockThatWasTakenLate)
{
  // The PG was down for 20 s
  auto take = lock(ClsLockType::EXCLUSIVE, "a", 1);
  auto held = assert_locked("a");
  run(take, {0ms, 20000ms, 19900ms});
  ASSERT_EQ(0, run(held, {20010ms, 20020ms, 20015ms}).rc);
  EXPECT_EQ("", wrong());

  // It can also have been taken at once, when only the reply was late
  start_with({});
  run(take, {0ms, 20000ms, 10ms});
  auto& expired = run(held, {10000ms, 10010ms, 10005ms});
  ASSERT_EQ(-EBUSY, expired.rc);
  EXPECT_EQ("", wrong());
  // But it does not last longer than it should
  expired.start_time = begin + 25s;
  expired.end_time = begin + 25s;
  expired.rc = expired.rvals[0] = 0;
  expired.version = 1;
  EXPECT_NE("", wrong());
}

TEST_F(ClientOpsUnknowns, OneThatExpiresInBetween)
{
  // No time at the start or the end of the first explains both others
  auto take = lock(ClsLockType::EXCLUSIVE, "a", 10);
  auto held = assert_locked("a");
  run(take, {0ms, 40000ms, 20000ms});
  ASSERT_EQ(0, run(held, {28000ms, 29000ms, 28500ms}).rc);
  ASSERT_EQ(-EBUSY, run(held, {31000ms, 32000ms, 31500ms}).rc);
  EXPECT_EQ("", wrong());
}

TEST_F(ClientOpsUnknowns, OpsThatWaitedPastAnExpiry)
{
  // One runs after the first lock has expired, and the next one before the
  // second lock has. Both were under way for a long time.
  auto one = lock(ClsLockType::EXCLUSIVE, "a", 10, "one");
  auto two = lock(ClsLockType::EXCLUSIVE, "a", 11, "two");
  run(one, {0ms, 10ms, 5ms});
  run(two, {20ms, 30ms, 25ms});
  auto take = lock(ClsLockType::EXCLUSIVE, "b", 0, "one");
  auto drop = unlock("a", "two");
  ASSERT_EQ(0, run(take, {1000ms, 40000ms, 10500ms}, 1).rc);
  ASSERT_EQ(0, run(drop, {1000ms, 40000ms, 10800ms}).rc);
  EXPECT_EQ("", wrong());

  // A lock that had expired when the op ran, though not when it was sent
  start_with({});
  run(one, {0ms, 10ms, 5ms});
  auto gone = unlock("a", "one");
  auto& r = run(gone, {1000ms, 40000ms, 30000ms});
  ASSERT_EQ(-ENOENT, r.rc);
  EXPECT_EQ("", wrong());
  r.end_time = begin + 2s;
  EXPECT_NE("", wrong());
}

TEST_F(ClientOpsUnknowns, OnlyTheAuditTells)
{
  // Whether the first holder is dropped does not show in the reply
  auto first = lock(ClsLockType::SHARED, "a", 5);
  run(first, {0ms, 10ms, 5ms});
  ASSERT_EQ("", wrong());
  next_burst();
  const auto before = osd;
  auto second = lock(ClsLockType::SHARED, "b", 3600);
  run(second, {1000ms, 9000ms, 8000ms});
  const auto one_holder = content();
  EXPECT_EQ("", wrong());
  burst.clear();
  osd = before;
  pg_version = before.version;
  run(second, {1000ms, 9000ms, 2000ms});
  const auto two_holders = content();
  EXPECT_GT(two_holders.xattrs.begin()->second.length(),
            one_holder.xattrs.begin()->second.length());
  EXPECT_EQ("", wrong());
  // The first had expired when this one was sent
  burst.back().start_time = begin + 6s;
  EXPECT_NE("", wrong());
}

TEST_F(ClientOpsUnknowns, ClocksThatDoNotAgree)
{
  // That of the OSD is 1.5 s ahead
  auto take = lock(ClsLockType::EXCLUSIVE, "a", 100);
  cls_lock_get_info_op g;
  g.name = "l";
  ROp info;
  info.call("lock", "get_info", g);
  run(take, {0ms, 10ms, 1505ms});
  run(info, {20ms, 30ms, 1525ms});
  EXPECT_NE("", wrong());
  for (auto [skew, right] : {std::pair(1000ms, false), std::pair(2000ms, true)}) {
    Checker checker(base, burst);
    checker.skew = skew;
    EXPECT_EQ(right, checker.check().has_value());
  }
}

TEST_F(ClientOpsUnknowns, ExpiryOutsideTheOp)
{
  auto take = lock(ClsLockType::EXCLUSIVE, "a", 100);
  run(take, {0ms, 1000ms, 900ms});
  EXPECT_EQ("", wrong());
  burst.back().end_time = begin + 100ms;
  EXPECT_NE("", wrong());
}

TEST_F(ClientOpsUnknowns, ReservationsAroundAStaleTime)
{
  // A client tells the OSD what is too old by its own clock. If nobody reserves
  // near that time, both agree on what is older.
  constexpr auto margin = clock_skew + 50ms;
  for (auto ahead : {-(clock_skew - 1ms), 0ms, clock_skew - 1ms}) {
    SCOPED_TRACE(ahead.count());
    start_with({});
    auto t = 1000ms;
    auto step = [&] (auto& op) -> auto& {
      t += 10ms;
      auto& r = run(op, {t, t + 5ms, t + 2ms + ahead});
      EXPECT_EQ(0, r.rc);
      return r;
    };
    cls_queue_init_op i;
    i.queue_size = 1 << 20;
    WOp init;
    init.create(true);
    init.call("2pc_queue", "2pc_queue_init", i);
    step(init);
    cls_2pc_queue_reserve_op r;
    r.size = 100;
    r.entries = 1;
    WOp reserve;
    reserve.call("2pc_queue", "2pc_queue_reserve", r);
    for (int n = 0; n < 8; ++n) {
      step(reserve);
    }
    t += margin;
    cls_2pc_queue_expire_op e;
    e.stale_time = ceph::coarse_real_time(begin.time_since_epoch() + t);
    t += margin;
    for (int n = 0; n < 8; ++n) {
      step(reserve);
    }
    WOp expire;
    expire.call("2pc_queue", "2pc_queue_expire_reservations", e);
    step(expire);
    ROp list;
    list.call("2pc_queue", "2pc_queue_list_reservations", bufferlist());
    auto& listed = step(list);
    cls_2pc_queue_reservations_ret left;
    auto p = listed.outs[0].cbegin();
    decode(left, p);
    EXPECT_EQ(8u, left.reservations.size());
    EXPECT_EQ("", wrong());
  }
}

TEST_F(ClientOpsUnknowns, KeysWithRandomNames)
{
  // A ping of an unknown site stores it under a new UUID, and a list has the
  // sites in the order of these
  auto call = [] (const char *method, auto... args) {
    bufferlist in;
    (encode(args, in), ...);
    WOp op;
    op.call("rbd", method, in);
    return op;
  };
  auto uuid = call("mirror_uuid_set", string("me"));
  auto mode = call("mirror_mode_set", uint32_t(1));
  vector<WOp> pings;
  for (int i = 0; i < 3; ++i) {
    pings.push_back(call("mirror_peer_ping", "site" + std::to_string(i),
                         "fsid" + std::to_string(i), uint8_t(1)));
  }
  ROp list;
  list.call("rbd", "mirror_peer_list", bufferlist());
  std::set<vector<char>> orders;
  for (int i = 0; i < 20; ++i) {
    SCOPED_TRACE(i);
    start_with({});
    int t = 0;
    auto step = [&] (auto& op) -> auto& {
      t += 10;
      auto& r = run(op, {t * 1ms, (t + 5) * 1ms, (t + 2) * 1ms});
      EXPECT_EQ(0, r.rc);
      return r;
    };
    step(uuid);
    step(mode);
    for (auto& ping : pings) {
      step(ping);
    }
    auto& r = step(list);
    const string all = r.outs[0].to_str();
    vector<char> order;
    for (size_t at = 0; (at = all.find("site", at)) != string::npos; at += 4) {
      order.push_back(all[at + 4]);
    }
    orders.insert(order);
    EXPECT_EQ("", wrong());
    // Another site
    string bad = all;
    bad[bad.find("site") + 4] = '7';
    r.outs[0] = bl(bad);
    EXPECT_NE("", wrong());
  }
  EXPECT_GT(orders.size(), 3u);
}

TEST_F(ClientOpsUnknowns, TimeCutInTwoByTheEndOfARing)
{
  constexpr size_t ring = 1000;
  // Add entries until each of the bytes of a time was the last one in the ring.
  // Who tells the time: the class puts the pieces together, a read does not
  auto fill = [&] (std::chrono::milliseconds window, int fifths, bool listed, bool was_read) {
    SCOPED_TRACE(fmt::format("{} ms, ran after {}/5 of that, list {}, read {}", window.count(),
                             fifths, listed, was_read));
    start_with({});
    auto init = gc_init(ring);
    ASSERT_EQ(0, run(init, {0ms, 1ms, 1ms}).rc);
    size_t tail = 0, cut = 1;
    for (int i = 1; cut < 8; ++i) {
      cls_rgw_gc_set_entry_op entry;
      entry.expiration_secs = 3600;
      const size_t left = ring + cut - tail - gc_length(entry.info);
      entry.info.tag = string(left < 100 ? left : 20, 't');
      tail += gc_length(entry.info);
      WOp add;
      add.call("rgw_gc", "rgw_gc_queue_enqueue", entry);
      const auto sent = i * (window + 60ms), ran = sent + window * fifths / 5;
      ASSERT_EQ(0, run(add, {sent, sent + window, ran}).rc);
      if (listed) {
        auto list = gc_list(false);
        ASSERT_EQ(0, run(list, {ran + 1ms, sent + window + 10ms, ran + 2ms}, 1).rc);
      }
      if (was_read) {
        ROp read;
        read.read(0, 1024 + ring, nullptr, nullptr);
        run(read, {ran + 1ms, sent + window + 10ms, ran + 3ms}, 1);
      }
      if (i > 1) {
        cls_rgw_gc_queue_remove_entries_op one;
        one.num_entries = 1;
        WOp remove;
        remove.call("rgw_gc", "rgw_gc_queue_remove_entries", one);
        const auto last = sent + window + 11ms;
        ASSERT_EQ(0, run(remove, {last, last + 9ms, last + 4ms}).rc);
      }
      ASSERT_EQ("", wrong()) << "entry " << i << " ends at " << tail;
      if (tail > ring) {
        // Another time than one at which the class can have run
        for (auto later : {window + 1s, -window - 1s}) {
          auto bad = content();
          string all = bad.data.to_str(), time(8, 0);
          auto at = [&] (int n) -> char& { return all[1024 + (tail - 8 + n) % ring]; };
          for (int n = 0; n < 8; ++n) {
            time[n] = at(n);
          }
          ceph::real_time t;
          bufferlist coded = bl(time);
          decode(t, coded);
          coded.clear();
          encode(t + later, coded);
          time = coded.to_str();
          for (int n = 0; n < 8; ++n) {
            at(n) = time[n];
          }
          bad.data = bl(all);
          ASSERT_NE("", wrong(bad));
        }
        tail -= ring;
        ++cut;
      }
      next_burst();
    }
  };
  for (auto window : {40ms, 6000ms, 9000ms}) {
    for (int fifths : {1, 2, 3, 4}) {
      fill(window, fifths, true, true);
      fill(window, fifths, true, false);
      fill(window, fifths, false, true);
      fill(window, fifths, false, false);
    }
  }
}

/// The methods that store or tell the time of the OSD, besides those of the
/// other tests
TEST_F(ClientOpsUnknowns, MethodsThatTakeTheTime)
{
  auto in = [] (const auto&... args) {
    using ceph::encode;
    bufferlist bl;
    (encode(args, bl), ...);
    return bl;
  };
  auto call = [] (const char *cls, const char *method, const auto& req) {
    WOp op;
    op.call(cls, method, req);
    return op;
  };
  auto ask = [] (const char *cls, const char *method, const auto& req) {
    ROp op;
    op.call(cls, method, req);
    return op;
  };
  const bufferlist none;
  // After these, the op runs with some other clock
  auto test = [&] (const char *what, auto op, auto... before) {
    using namespace std::chrono;
    constexpr auto sent = 5000ms, answered = 5010ms;
    auto run_at = [&] (milliseconds ran) {
      SCOPED_TRACE(fmt::format("{} at {} ms", what, ran.count()));
      start_with({});
      auto t = 0ms;
      [[maybe_unused]] auto step = [&] (auto& o) {
        t += 10ms;
        EXPECT_EQ(0, run(o, {t, t + 5ms, t + 2ms}).rc);
      };
      (step(before), ...);
      EXPECT_EQ("", wrong());
      next_burst();
      EXPECT_EQ(0, run(op, {sent, answered, ran}).rc);
      return wrong();
    };
    for (auto ran : {sent - clock_skew + 1ms, sent, sent + 5ms, answered,
                     answered + clock_skew - 1ms}) {
      EXPECT_EQ("", run_at(ran)) << what << " at " << ran.count() << " ms";
    }
    for (auto ran : {sent - 2s, sent - clock_skew - 5ms, answered + clock_skew + 5ms,
                     answered + 2s}) {
      EXPECT_NE("", run_at(ran)) << what << " at " << ran.count() << " ms";
    }
  };

  auto create = [&] {
    return call("rbd", "create", in(uint64_t(1) << 30, uint8_t(22), uint64_t(1),
                                    string("rbd_data.1"), int64_t(-1)));
  };
  test("rbd create", create());
  test("rbd snapshot_add", call("rbd", "snapshot_add", in(string("snap"), uint64_t(4))),
       create());
  test("rbd set_access_timestamp", call("rbd", "set_access_timestamp", none), create());
  test("rbd set_modify_timestamp", call("rbd", "set_modify_timestamp", none), create());
  auto uuid = [&] { return call("rbd", "mirror_uuid_set", in(string("me"))); };
  auto mode = [&] { return call("rbd", "mirror_mode_set", in(uint32_t(1))); };
  test("rbd mirror_peer_ping",
       call("rbd", "mirror_peer_ping", in(string("site"), string("fsid"), uint8_t(1))),
       uuid(), mode());
  // MirrorImage and MirrorImageSiteStatus: this does not link with their encode()
  bufferlist image = in(string("image")), status = in(string("global"));
  {
    using ceph::encode;
    ENCODE_START(2, 1, image);
    encode(string("global"), image);
    encode(uint8_t(1), image);                          // enabled
    encode(uint8_t(0), image);                          // journal
    ENCODE_FINISH(image);
  }
  {
    using ceph::encode;
    ENCODE_START(1, 1, status);
    encode(uint8_t(4), status);                         // replaying
    encode(string("description"), status);
    encode(utime_t(), status);                          // last_update
    encode(true, status);                               // up
    ENCODE_FINISH(status);
  }
  test("rbd mirror_image_status_set", call("rbd", "mirror_image_status_set", status),
       uuid(), mode(), call("rbd", "mirror_image_set", image));

  namespace fifo = rados::cls::fifo::op;
  fifo::init_part part;
  part.params = {65536, 4096, 32768};
  fifo::push_part push;
  for (auto& data : {"first", "the second"}) {
    push.data_bufs.push_back(bl(data));
    push.total_len += push.data_bufs.back().length();
  }
  auto init_part = [&] { return call("fifo", fifo::INIT_PART, part); };
  test("fifo init_part", init_part());
  test("fifo push_part", call("fifo", fifo::PUSH_PART, push), init_part());

  cls_otp_set_otp_op otp;
  auto& device = otp.entries.emplace_back();
  device.id = "device";
  device.seed = "0123456789abcdef";
  device.seed_type = rados::cls::otp::OTP_SEED_HEX;
  auto set = [&] { return call("otp", "otp_set", otp); };
  cls_otp_check_otp_op check;
  check.id = "device";
  check.val = "none";
  check.token = "token";
  test("otp check", call("otp", "otp_check", check), set());
  test("otp get_current_time", ask("otp", "get_current_time", cls_otp_get_current_time_op()),
       set());

  namespace sem_set = cls::sem_set;
  auto up = [&] { return call("sem_set", sem_set::INCREMENT, sem_set::increment("key")); };
  test("sem_set decrement", call("sem_set", sem_set::DECREMENT, sem_set::decrement("key")),
       up(), up());

  auto index = [&] { return call("rgw", RGW_BUCKET_INIT_INDEX, none); };
  bufferlist prepare;                   // rgw_cls_obj_prepare_op, see link_olh()
  {
    using ceph::encode;
    ENCODE_START(7, 5, prepare);
    encode(uint8_t(CLS_RGW_OP_ADD), prepare);
    encode(string("tag"), prepare);
    encode(string(), prepare);                          // locator
    encode(false, prepare);                             // log_op
    encode(cls_rgw_obj_key("key"), prepare);
    encode(uint16_t(0), prepare);                       // bilog_flags
    encode(std::set<string>(), prepare);                // zones_trace
    ENCODE_FINISH(prepare);
  }
  test("rgw bucket_prepare_op", call("rgw", RGW_BUCKET_PREPARE_OP, prepare), index());
  test("rgw bi_log_resync", call("rgw", RGW_BI_LOG_RESYNC, none), index());
  test("rgw bi_log_stop", call("rgw", RGW_BI_LOG_STOP, none), index());

  cls_rgw_gc_set_entry_op entry;
  entry.expiration_secs = 3600;
  entry.info.tag = "tag";
  cls_rgw_gc_defer_entry_op defer;
  defer.expiration_secs = 7200;
  defer.tag = "tag";
  auto set_entry = [&] { return call("rgw", RGW_GC_SET_ENTRY, entry); };
  test("rgw gc_set_entry", set_entry());
  test("rgw gc_defer_entry", call("rgw", RGW_GC_DEFER_ENTRY, defer), set_entry());

  cls_rgw_gc_queue_init_op queue;
  queue.size = 4096;
  queue.num_deferred_entries = 10;
  cls_rgw_gc_queue_defer_entry_op update;
  update.expiration_secs = 7200;
  update.info.tag = "tag";
  auto init = [&] { return call("rgw_gc", RGW_GC_QUEUE_INIT, queue); };
  auto enqueue = [&] { return gc_enqueue("tag", 3600); };
  test("rgw_gc enqueue", enqueue(), init());
  test("rgw_gc update_entry", call("rgw_gc", RGW_GC_QUEUE_UPDATE_ENTRY, update),
       init(), enqueue());
}

/// Another OSD may answer a read, and its clock may be behind that of the
/// primary. What the primary has just stored may then not have expired yet.
TEST_F(ClientOpsUnknowns, ListFromAnOsdWhoseClockIsBehind)
{
  cls_rgw_gc_list_op l;
  l.max = 1000;
  l.expired_only = true;
  auto list = [&] (bool queue) {
    ROp op;
    op.call(queue ? "rgw_gc" : "rgw", queue ? RGW_GC_QUEUE_LIST_ENTRIES : RGW_GC_LIST, l);
    return op;
  };
  auto add = [&] (bool queue, int i) {
    cls_rgw_gc_set_entry_op entry;
    entry.info.tag = fmt::format("tag{:03}", i);
    WOp op;
    op.call(queue ? "rgw_gc" : "rgw", queue ? RGW_GC_QUEUE_ENQUEUE : RGW_GC_SET_ENTRY, entry);
    return op;
  };
  auto count = [] (const Record& r) {
    cls_rgw_gc_list_ret ret;
    auto p = r.outs[0].cbegin();
    decode(ret, p);
    return ret.entries.size();
  };
  constexpr auto most = clock_skew - 1ms;
  for (bool queue : {true, false}) {
    // Entries that expire at once, added one after the other or at the same time
    for (bool in_flight : {false, true}) {
      constexpr int entries = 30;
      auto test = [&] (auto primary, auto replica, size_t listed) {
        SCOPED_TRACE(fmt::format("queue {}, in flight {}, primary {} ms, replica {} ms", queue,
                                 in_flight, primary.count(), replica.count()));
        start_with({});
        if (queue) {
          auto init = gc_init(65536);
          ASSERT_EQ(0, run(init, {500ms, 501ms, 501ms + primary}).rc);
        }
        for (int i = 0; i < entries; ++i) {
          auto one = add(queue, i);
          const auto ran = 1001ms + i * 2ms;
          const When alone{ran - 1ms, ran, ran + primary};
          const When together{1000ms, 1001ms + entries * 2ms, ran + primary};
          ASSERT_EQ(0, run(one, in_flight ? together : alone).rc);
        }
        auto op = list(queue);
        const auto sent = 1002ms + entries * 2ms;
        auto& r = run(op, {sent, sent + 2ms, sent + 2ms + replica}, 1);
        r.any_replica = true;
        EXPECT_EQ(listed, count(r));
        EXPECT_EQ("", wrong());
      };
      test(0ms, 0ms, entries);
      test(0ms, -6ms, entries - 1);
      test(0ms, -40ms, entries - 18);
      test(40ms, 0ms, entries - 18);
      test(60ms, 20ms, entries - 18);
      test(0ms, -290ms, 0);
      test(most, -most, 0);
    }
    // It is too late for that, or one is missing before the last
    for (auto sent : {1010ms + 2 * clock_skew, 1006ms}) {
      start_with({});
      if (queue) {
        auto init = gc_init(65536);
        ASSERT_EQ(0, run(init, {500ms, 501ms, 501ms}).rc);
      }
      auto one = add(queue, 1), two = add(queue, 2);
      ASSERT_EQ(0, run(one, {1000ms, 1001ms, 1001ms}).rc);
      ASSERT_EQ(0, run(two, {1003ms, 1004ms, 1004ms}).rc);
      auto op = list(queue);
      auto& r = run(op, {sent, sent + 2ms, sent < 1100ms ? sent : 1002ms}, 1);
      r.any_replica = true;
      if (sent < 1100ms) {
        ASSERT_EQ(2u, count(r));
        cls_rgw_gc_list_ret ret;
        auto p = r.outs[0].cbegin();
        decode(ret, p);
        ret.entries.pop_front();
        r.outs[0].clear();
        encode(ret, r.outs[0]);
      } else {
        ASSERT_EQ(1u, count(r));
      }
      EXPECT_NE("", wrong());
    }
  }
}

/// The model runs each op once more, a moment later, to find what it made up in
/// the output. If something expires in that moment, there is more in it.
TEST_F(ClientOpsUnknowns, ListOfWhatExpiresJustThen)
{
  auto init = gc_init(1000);
  auto first = gc_enqueue("first", 0), second = gc_enqueue("second", 1);
  ASSERT_EQ(0, run(init, {0ms, 1ms, 1ms}).rc);
  ASSERT_EQ(0, run(first, {10ms, 12ms, 11ms}).rc);
  ASSERT_EQ(0, run(second, {20ms, 22ms, 21ms}).rc);
  // This one tells the time of the second entry, but not that of the first
  cls_rgw_gc_obj_info info;
  info.tag = "first";
  auto rest = gc_list(false, "0/" + std::to_string(1024 + gc_length(info)));
  ASSERT_EQ(0, run(rest, {23ms, 25ms, 24ms}, 1).rc);
  auto count = [] (const Record& r) {
    cls_rgw_gc_list_ret ret;
    auto p = r.outs[0].cbegin();
    decode(ret, p);
    return ret.entries.size();
  };
  ASSERT_EQ(1u, count(burst.back()));
  // The list of what has expired cannot have run much before the second did. It
  // asks for the time once for each entry, 1 us apart in the model.
  const auto expires = begin + 1021ms;
  auto write = write_op(3000, "data");
  auto& last_write = run(write, {1019ms, 1020ms, 1020ms});
  last_write.start_time = expires - 2500ns;
  last_write.end_time = expires;
  auto expired = gc_list(true);
  auto& list = run(expired, {1021ms, 1022ms, 1020ms}, 1);
  ASSERT_EQ(1u, count(list));
  list.start_time = list.end_time = expires - 1600ns;
  EXPECT_EQ("", wrong());
}

TEST_F(ClientOpsUnknowns, EpochsInTheOlhLogGoUp)
{
  // The epoch of an entry is the time at which it was added. A gateway deletes
  // all up to one that it read.
  auto epochs = [] (const Record& r) {
    rgw_cls_read_olh_log_ret ret;
    auto p = r.outs[0].cbegin();
    decode(ret, p);
    vector<uint64_t> found;
    for (auto& [epoch, entries] : ret.log) {
      found.push_back(epoch);
    }
    return found;
  };
  WOp init;
  init.create(false);
  init.call("rgw", "bucket_init_index", bufferlist());
  ASSERT_EQ(0, run(init, {0ms, 1ms, 1ms}).rc);
  auto one = link_olh("one"), two = link_olh("two");
  auto read = read_olh_log();
  ASSERT_EQ(0, run(one, {10ms, 30ms, 25ms}).rc);
  const auto first = epochs(run(read, {24ms, 27ms, 26ms}, 2));
  ASSERT_EQ(1u, first.size());
  // Sent long before the first one ran
  ASSERT_EQ(0, run(two, {11ms, 35ms, 32ms}, 1).rc);
  rgw_cls_trim_olh_log_op t;
  t.olh.name = "key";
  t.olh_tag = "olh";
  t.ver = first[0];
  WOp trim;
  trim.call("rgw", "bucket_trim_olh_log", t);
  ASSERT_EQ(0, run(trim, {28ms, 40ms, 36ms}, 2).rc);
  auto& last = run(read, {37ms, 45ms, 42ms}, 3);
  ASSERT_EQ(1u, epochs(last).size());
  EXPECT_GT(epochs(last)[0], first[0]);
  EXPECT_EQ("", wrong());
  // The entry of the second one got lost
  last.outs[0].clear();
  encode(rgw_cls_read_olh_log_ret(), last.outs[0]);
  EXPECT_NE("", wrong());
}

/// The hosts of the OSDs have clocks of their own. What a method compares with
/// its own time has another result then.
TEST_F(ClientOpsUnknowns, LocksWithAClockOfTheOsdThatDiffers)
{
  auto first = lock(ClsLockType::EXCLUSIVE, "a", 1);
  auto second = lock(ClsLockType::EXCLUSIVE, "b", 1);
  auto write = write_op(0, "data");
  for (auto ahead : {-(clock_skew - 1ms), -250ms, 0ms, 250ms, clock_skew - 1ms}) {
    SCOPED_TRACE(ahead.count());
    start_with(World());
    ASSERT_EQ(0, run(first, {1000ms, 1002ms, 1001ms + ahead}).rc);
    ASSERT_EQ("", wrong());
    EXPECT_TRUE(needs_audit);           // which tells when it expires
    EXPECT_LE(std::chrono::abs(after.ahead.guess() - ahead), 4ms);
    next_burst();
    run(write, {1980ms, 1982ms, 1981ms + ahead});
    ASSERT_EQ(-EBUSY, run(second, {1990ms, 1992ms, 1991ms + ahead}, 1).rc);
    ASSERT_EQ("", wrong());
    next_burst();
    run(write, {2003ms, 2004ms, 2004ms + ahead});
    ASSERT_EQ(0, run(second, {2005ms, 2007ms, 2006ms + ahead}, 1).rc);
    EXPECT_EQ("", wrong());
    next_burst();
    // The PG moves to an OSD with a clock that is right
    if (ahead < 0ms) {
      ASSERT_EQ(0, run(first, {2900ms, 2902ms, 3007ms}).rc) << "expired";
    }
    EXPECT_EQ("", wrong());
  }
}

/// The PG has moved to an OSD whose clock is behind that of the last one. If no
/// reply tells the time, the model has to try those of the others that it knows.
TEST_F(ClientOpsUnknowns, ClockOfAnotherOsd)
{
  auto ns = [&] (auto sent) {
    return uint64_t(std::chrono::nanoseconds((begin + sent).time_since_epoch()).count());
  };
  auto offset = [] (std::chrono::milliseconds ahead) {
    return ClockOffset{true, ahead - 1ms, ahead + 1ms};
  };
  WOp init;
  init.create(false);
  init.call("rgw", "bucket_init_index", bufferlist());
  auto start = [&] (std::chrono::milliseconds ahead) {
    start_with(World());
    ASSERT_EQ(0, run(init, {300ms, 301ms, 301ms + ahead}).rc);
    ASSERT_EQ("", wrong());
    next_burst();
    // Known since then: its last write was at that time
    base.ahead = offset(ahead);
    base.clock = begin + 301ms + ahead;
  };

  // Each of these epochs is later than the time of the OSD, but not than that of
  // the last one. That is in the log, and only a read at the end shows it.
  constexpr auto behind = -250ms;
  start(0ms);
  constexpr int n = 4;
  for (int i = 0; i < n; ++i) {
    const auto sent = 320ms + i * 20ms;
    auto one = link_olh("one" + std::to_string(i), ns(sent - 100ms));
    auto two = link_olh("two" + std::to_string(i));
    ASSERT_EQ(0, run(one, {sent, sent + 2ms, sent + 1ms + behind}).rc);
    ASSERT_EQ(0, run(two, {sent + 10ms, sent + 12ms, sent + 11ms + behind}).rc);
  }
  auto read = read_olh_log();
  run(read, {500ms, 502ms, 501ms + behind}, 2);
  Checker lost(base, burst);
  EXPECT_FALSE(lost.check());
  Checker checker(base, burst);
  checker.clocks = {offset(200ms), offset(behind)};
  auto w = checker.check();
  ASSERT_TRUE(w) << checker.explain();
  // At once, as the last write was earlier by that clock, too
  EXPECT_LE(checker.steps, 500);
  EXPECT_LE(std::chrono::abs(w->ahead.guess() - behind), 4ms);

  // One op alone may run before the last write did, by the clock of its OSD
  start(250ms);
  auto one = link_olh("one", ns(500ms)), two = link_olh("two");
  ASSERT_EQ(0, run(one, {310ms, 312ms, 561ms}).rc);
  ASSERT_EQ("", wrong());
  next_burst();
  base.ahead = offset(250ms);
  base.clock = begin + 561ms;
  ASSERT_EQ(0, run(two, {320ms, 322ms, 321ms}).rc);
  run(read, {330ms, 332ms, 331ms}, 2);
  EXPECT_EQ("", wrong());
}

/// The search can have several clocks to try, and a full pool to allow for. All of
/// that has one limit, and what cannot make a difference is not tried.
TEST_F(ClientOpsUnknowns, WhatACheckMayCost)
{
  auto make = write_op(0, "aaaa");
  run(make, {0ms, 1ms, 1ms});
  ASSERT_EQ("", wrong());
  next_burst();
  // Locks that all ask for the time, and a read that is wrong
  constexpr int n = 12;
  for (int i = 0; i < n; ++i) {
    auto take = lock(ClsLockType::SHARED, "c" + std::to_string(i), 100);
    run(take, {10ms, 100ms, 20ms + i * 1ms}, i % 3);
  }
  ROp read;
  read.read(0, 0, nullptr, nullptr);
  run(read, {15ms, 100ms, 40ms}, 4).outs[0] = bl("bbbb");
  auto cost = [&] (int patience, bool full) {
    for (auto& r : burst) {
      r.full_try = r.passes_full = r.may_write;
      r.ran_again = full;
    }
    Checker checker(base, burst);
    checker.patience = patience;
    for (int i = 1; i <= 6; ++i) {
      const auto ahead = i * 40ms;
      checker.clocks.push_back({true, ahead, ahead + 1ms});
    }
    EXPECT_FALSE(checker.check());
    EXPECT_EQ(patience < 1000, checker.undecided());
    return checker.steps;
  };
  for (bool full : {false, true}) {
    EXPECT_GE(cost(50, full), 50 * (Checker::max_patience - 1));
    EXPECT_LE(cost(50, full), 50 * (Checker::max_patience + 1));
  }
  EXPECT_EQ(cost(50000, false), cost(50000, true));
}

/// Nothing waited for long, so many ops that ask for the time do not keep the
/// checker from saying that a read is wrong
TEST_F(ClientOpsUnknowns, WrongReadAmongManyLocks)
{
  auto make = write_op(0, "aaaa");
  run(make, {0ms, 1ms, 1ms});
  ASSERT_EQ("", wrong());
  next_burst();
  for (int i = 0; i < 40; ++i) {
    auto take = lock(ClsLockType::SHARED, "c" + std::to_string(i), 100);
    run(take, {10ms, 100ms, 20ms + i * 1ms}, i % 3);
  }
  ROp read;
  read.read(0, 0, nullptr, nullptr);
  run(read, {15ms, 100ms, 70ms}, 4).outs[0] = bl("bbbb");
  Checker checker(base, burst);
  checker.clocks.push_back({true, 40ms, 41ms});
  EXPECT_FALSE(checker.check());
  EXPECT_FALSE(checker.undecided()) << checker.steps << " steps";
}

/// If no reply tells when an op ran, any time that explains the results may be
/// far off. The next burst does not have to be later than that.
TEST_F(ClientOpsUnknowns, ATimeThatNoReplyTold)
{
  auto first = lock(ClsLockType::EXCLUSIVE, "a", 1);
  auto second = lock(ClsLockType::EXCLUSIVE, "b", 1);
  constexpr auto ahead = clock_skew - 10ms;
  start_with(World());
  ASSERT_EQ(0, run(first, {1000ms, 1002ms, 1001ms}).rc);
  ASSERT_EQ("", wrong());
  next_burst();
  ASSERT_EQ(0, run(second, {1720ms, 1722ms, 1721ms + ahead}).rc) << "expired";
  ASSERT_EQ("", wrong());
  EXPECT_LE(after.clock, begin + 1722ms);
}

TEST_F(ClientOpsUnknowns, EpochsWithAClockOfTheOsdThatDiffers)
{
  auto ns = [&] (auto sent) {
    return uint64_t(std::chrono::nanoseconds((begin + sent).time_since_epoch()).count());
  };
  WOp init;
  init.create(false);
  init.call("rgw", "bucket_init_index", bufferlist());
  for (auto ahead : {-(clock_skew - 1ms), -250ms, 0ms, 250ms, clock_skew - 1ms}) {
    SCOPED_TRACE(ahead.count());
    start_with(World());
    ASSERT_EQ(0, run(init, {300ms, 301ms, 301ms + ahead}).rc);
    // One has the time of its client, and the next one that of the OSD. If that
    // is earlier, the log says that it is stale.
    auto one = link_olh("one", ns(310ms)), two = link_olh("two");
    ASSERT_EQ(0, run(one, {310ms, 312ms, 311ms + ahead}).rc);
    ASSERT_EQ(0, run(two, {311ms, 315ms, 313ms + ahead}, 1).rc);
    auto read = read_olh_log();
    run(read, {320ms, 322ms, 321ms + ahead}, 2);
    EXPECT_EQ("", wrong());
    next_burst();
    // Now it is known how far it is ahead, so that other times fit at once
    auto three = link_olh("three", ns(400ms)), four = link_olh("four");
    run(three, {400ms, 402ms, 401ms + ahead});
    run(four, {410ms, 412ms, 411ms + ahead}, 1);
    EXPECT_EQ("", wrong());
    EXPECT_LE(std::chrono::abs(after.ahead.guess() - ahead), 4ms);
    next_burst();
  }
}

/// The version that both report was made by one, and the other had nothing to do
TEST_F(ClientOpsUnknowns, WhichOfTwoWritesMadeTheVersion)
{
  auto make = write_op(0, "aaaaaaaa");
  WOp zero, trimtrunc;
  zero.zero(0, 100);
  trimtrunc.raw().add_op(CEPH_OSD_OP_TRIMTRUNC);
  trimtrunc.truncated(3, 4);
  ROp stat;
  stat.stat2(nullptr, nullptr, nullptr);
  const SnapContext none, newer(5, {5});
  for (auto op : {&zero, &trimtrunc}) {
    for (bool sent_first : {true, false}) {
      for (auto& [first, second] : {std::pair(none, newer), std::pair(newer, none),
                                    std::pair(none, none)}) {
        SCOPED_TRACE(fmt::format("{} sent first {} {} {}", op == &zero ? "zero" : "trimtrunc",
                                 sent_first, fmt::streamed(first), fmt::streamed(second)));
        start_with(World());
        run(make, {0ms, 1ms, 1ms});
        ASSERT_EQ("", wrong());
        next_burst();
        const auto a = run(*op, {sent_first ? 10ms : 11ms, 20ms, 15ms}, 1, first).version;
        const auto b = run(*op, {sent_first ? 11ms : 10ms, 20ms, 16ms}, 2, second).version;
        ASSERT_EQ(a, b);
        EXPECT_EQ("", wrong(osd.clones.empty() ? audit() : audit({5})));
        EXPECT_TRUE(needs_audit);
        next_burst();
        run(stat, {30ms, 31ms, 31ms});
        EXPECT_EQ("", wrong());
        EXPECT_FALSE(needs_audit);
        next_burst();
      }
    }
  }
}

/// The MDS truncates without an mtime, and then that of the object stays
TEST_F(ClientOpsUnknowns, MtimeAfterAWriteWithoutOne)
{
  auto make = write_op(0, "aaaaaaaa");
  WOp trimtrunc;
  trimtrunc.raw().add_op(CEPH_OSD_OP_TRIMTRUNC);
  trimtrunc.truncated(3, 4);
  run(make, {0ms, 1ms, 1ms});
  no_mtime = true;
  run(trimtrunc, {2ms, 3ms, 3ms});
  no_mtime = false;
  run(trimtrunc, {4ms, 5ms, 5ms});      // nothing left to do
  ASSERT_EQ(burst[1].version, burst[2].version);
  auto real = content();
  EXPECT_EQ(utime_t(begin), real.mtime);
  EXPECT_EQ("", wrong(real));
  for (auto t : {utime_t(), utime_t(begin + 2ms), utime_t(begin + 4ms)}) {
    real.mtime = t;
    EXPECT_NE("", wrong(real)) << t;
  }
}

/// and it can be left in a clone only
TEST_F(ClientOpsUnknowns, WhichOfTwoWritesMadeTheClone)
{
  auto make = write_op(0, "aaaaaaaa"), change = write_op(0, "b");
  WOp zero;
  zero.zero(0, 100);
  run(make, {0ms, 1ms, 1ms});
  ASSERT_EQ("", wrong());
  next_burst();
  run(zero, {11ms, 20ms, 15ms}, 1);
  run(zero, {10ms, 20ms, 16ms}, 2);
  run(change, {21ms, 22ms, 22ms}, 0, SnapContext(9, {9}));
  EXPECT_EQ("", wrong(audit({9})));
  EXPECT_TRUE(needs_audit);
}

TEST_F(ClientOpsUnknowns, WriteOfABlocklistedClientUntilTheAudit)
{
  auto make = write_op(0, "aaaaaaaa"), fenced = write_op(4, "bbbb"), next = write_op(0, "cc");
  ROp stat;
  stat.stat(nullptr, nullptr, nullptr);
  auto others = [&] {
    run(next, {20ms, 30ms, 25ms});
    run(stat, {40ms, 50ms, 45ms});
  };
  // It got in, and all that the others are told is a size
  run(make, {0ms, 1ms, 1ms});
  const auto before = osd;
  fence(run(fenced, {10ms, 15ms, 12ms}, 1));
  others();
  EXPECT_EQ("ccaabbbb", content().data.to_str());
  EXPECT_EQ("", wrong());
  EXPECT_EQ("ccaabbbb", after.head.data.read(0, 8).to_str());
  auto bad = content();
  bad.data = bl("ccaabbaa");
  EXPECT_NE("", wrong(bad));
  // The OSD knew that it had to refuse it
  burst[1].refused = true;
  EXPECT_NE("", wrong());
  bad.data = bl("ccaaaaaa");
  EXPECT_EQ("", wrong(bad));

  // It did not get in
  osd = before;
  pg_version = before.version;
  errors = 3;
  burst.resize(2);
  burst[1].refused = false;
  others();
  EXPECT_EQ("ccaaaaaa", content().data.to_str());
  EXPECT_EQ("", wrong());
  EXPECT_EQ("ccaaaaaa", after.head.data.read(0, 8).to_str());
}

TEST_F(ClientOpsUnknowns, VersionOfTheLastWriteOfABlocklistedClient)
{
  auto make = write_op(0, "aaaa"), fenced = write_op(0, "bbbb");
  run(make, {0ms, 1ms, 1ms});
  errors = 5;
  fence(run(fenced, {10ms, 15ms, 12ms}, 1));
  EXPECT_EQ(7u, content().version);
  EXPECT_EQ("", wrong());
  EXPECT_EQ(7u, after.head.user_version);
  EXPECT_EQ(7u, after.version);
  auto bad = content();
  bad.version = 1;
  EXPECT_NE("", wrong(bad));
}

/// The version of an op that found nothing is that of the PG, so the write that
/// nobody knows of may still have another one
TEST_F(ClientOpsUnknowns, WriteOfABlocklistedClientAfterAnEnoent)
{
  auto make = write_op(0, "aaaa"), fenced = write_op(0, "bbbb"), gone = unlock("a");
  apply(make);
  base.version = base.head.user_version = 100;
  start_with(base);
  auto& r = run(gone, {0ms, 10ms, 1ms});
  ASSERT_EQ(-ENOENT, r.rc);
  r.version = pg_version = 101;
  errors = 3;
  fence(run(fenced, {0ms, 15ms, 12ms}, 1));
  ASSERT_EQ(105u, content().version);
  EXPECT_EQ("", wrong());
  EXPECT_EQ(105u, after.head.user_version);
}

/// An OSD learns some time later that a snapshot was removed. Until then it
/// makes a clone for it.
TEST_F(ClientOpsUnknowns, SnapshotThatTheOSDStillHas)
{
  auto make = write_op(0, "aaaa"), change = write_op(0, "bb");
  WOp del, again;
  del.remove();
  again.create(false);
  again.setxattr("parent", bl("backtrace"));
  const SnapContext old(5, {5}), current(5, {});
  apply(make);
  const auto start = base;
  for (bool knows : {false, true}) {
    for (bool written : {false, true}) {
      for (bool at_once : {false, true}) {
        SCOPED_TRACE(fmt::format("knows {} written {} at once {}", knows, written, at_once));
        start_with(start);
        base.remove_snap(5);
        auto send = [&] (WOp& op, std::chrono::milliseconds t, SnapContext snapc) {
          run(op, {t, t + 1ms, t + 1ms}, 0, snapc);
          if (knows) {
            osd.finish_trim();          // there never was a clone
          }
        };
        if (knows) {
          osd.remove_snap(5);
        }
        if (written) {
          send(change, 0ms, old);
          if (!at_once) {
            EXPECT_EQ("", wrong());
            EXPECT_EQ(!knows, !after.trimming.empty());
            next_burst();
          }
          send(del, 2ms, current);
        } else {
          send(del, 2ms, old);
        }
        EXPECT_EQ(!knows, osd.head.whiteout);
        if (!at_once) {
          EXPECT_EQ("", wrong());
          EXPECT_EQ(!knows, after.head.whiteout);
          next_burst();
        }
        send(again, 4ms, SnapContext());
        EXPECT_EQ(knows ? 0u : 5u, osd.ss.seq);
        EXPECT_EQ("", wrong());
        EXPECT_EQ(osd.ss.seq, after.ss.seq);
        next_burst();
        // Once the clone is gone a delete leaves nothing
        osd.remove_snap(5);
        osd.finish_trim();
        EXPECT_EQ("", wrong());
        next_burst();
        run(del, {6ms, 7ms, 7ms}, 0, current);
        EXPECT_FALSE(osd.head.exists);
        EXPECT_EQ("", wrong());
        EXPECT_FALSE(after.head.exists);
      }
    }
  }
  // It has to know of one that was removed before that, and makes none for it
  start_with(start);
  base.removed_snaps.insert(5);
  run(del, {0ms, 1ms, 1ms}, 0, current);
  auto bad = audit();
  bad.snaps.rc = 0;
  EXPECT_NE("", wrong(bad));
}

/// A client may still have a snapshot in its context when the last clone is gone,
/// and the object has been made again by one that sends no context
TEST_F(ClientOpsUnknowns, DeletedSnapshotInTheContextForANewObject)
{
  auto make = write_op(0, "aaaa"), change = write_op(0, "bb");
  WOp del, again;
  del.remove();
  again.create(true);
  const SnapContext old(5, {5});
  run(make, {0ms, 1ms, 1ms});
  run(del, {2ms, 3ms, 3ms}, 0, old);
  ASSERT_EQ("", wrong(audit({5})));
  next_burst();
  for (auto w : {&base, &osd}) {
    ASSERT_TRUE(w->head.whiteout);
    w->remove_snap(5);
    w->reset_object();
  }
  const auto gone = base;
  EXPECT_EQ(2u, gone.version);
  // An OSD forgets it when the monitors have told all that it is purged
  for (bool ignored : {true, false}) {
    start_with(gone);
    osd.finish_trim();
    if (!ignored) {
      osd.removed_snaps.clear();
    }
    run(again, {4ms, 5ms, 5ms});
    run(change, {6ms, 7ms, 7ms}, 1, old);
    EXPECT_EQ(ignored, osd.clones.empty());
    EXPECT_EQ("", wrong());
    EXPECT_TRUE(after.clones.empty());
    EXPECT_EQ(ignored, after.trimming.empty());
  }
}

/// One lock after the other expires while an op is under way
TEST_F(ClientOpsUnknowns, OpBetweenTwoExpiries)
{
  cls_lock_get_info_op g;
  g.name = "l";
  ROp info;
  info.call("lock", "get_info", g);
  auto a = lock(ClsLockType::SHARED, "a", 1), b = lock(ClsLockType::SHARED, "b", 1),
    c = lock(ClsLockType::SHARED, "c", 1), d = lock(ClsLockType::SHARED, "d", 1);
  cls_lock_get_info_reply reply;
  auto holders = [&] {
    auto p = burst.back().outs[0].cbegin();
    decode(reply, p);
    return reply.lockers.size();
  };
  run(a, {300ms, 300ms, 300ms});
  run(b, {450ms, 450ms, 450ms});
  ASSERT_EQ(0, run(info, {1000ms, 2000ms, 1400ms}).rc);
  ASSERT_EQ(1u, holders());
  EXPECT_EQ("", wrong());
  // It never had only the one that expires first
  auto holder = reply.lockers.extract(reply.lockers.begin());
  ASSERT_EQ("b", holder.key().cookie);
  holder.key().cookie = "a";
  reply.lockers.insert(std::move(holder));
  burst.back().outs[0].clear();
  encode(reply, burst.back().outs[0], 0);
  EXPECT_NE("", wrong());

  // Of a write only the audit shows how many had
  start_with({});
  run(a, {0ms, 0ms, 0ms});
  run(b, {100ms, 100ms, 100ms});
  run(c, {200ms, 200ms, 200ms});
  EXPECT_EQ("", wrong());
  next_burst();
  run(d, {500ms, 1210ms, 1120ms});
  run(info, {1210ms, 1210ms, 1210ms});
  ASSERT_EQ(1u, holders());
  burst.pop_back();
  EXPECT_EQ("", wrong());
}

/// Only what the next ops see tells when a lock was taken that waited for seconds
TEST_F(ClientOpsUnknowns, LockThatWaitedForSeconds)
{
  auto a = lock(ClsLockType::EXCLUSIVE, "a", 1), b = lock(ClsLockType::EXCLUSIVE, "b", 1);
  // answered long after it ran, or sent long before
  for (const When& first : {When{0ms, 8000ms, 6950ms}, {0ms, 8900ms, 8300ms},
                            {0ms, 30000ms, 17100ms}, {0ms, 8910ms, 8300ms}}) {
    SCOPED_TRACE(first.ran.count());
    start_with({});
    const auto over = first.ran + 1000ms;
    EXPECT_EQ(0, run(a, first).rc);
    EXPECT_EQ(-EBUSY, run(b, {over - 50ms, over - 20ms, over - 30ms}, 1).rc);
    EXPECT_EQ(0, run(b, {over + 5ms, over + 20ms, over + 10ms}, 1).rc);
    EXPECT_EQ("", wrong());
    // Its client may have been blocklisted meanwhile
    fence(burst[0]);
    EXPECT_EQ("", wrong());
  }
  // This one was not over: it was sent too late for that
  start_with({});
  run(a, {5000ms, 9000ms, 8000ms});
  EXPECT_EQ(0, run(b, {9100ms, 9110ms, 9105ms}, 1).rc);
  burst[0].start_time = begin + 8800ms;
  EXPECT_NE("", wrong());
  EXPECT_FALSE(undecided);
}

/// The PG was peering two or three times. A lock was taken after each of them, when
/// the one before was over, and no lock is left to tell when that was. Seen in the
/// rados:thrash-stretch suite, with two.
class ClientOpsStalls : public ClientOpsUnknowns,
                        public ::testing::WithParamInterface<int> {};

TEST_P(ClientOpsStalls, LocksThatWaitedForSeconds)
{
  auto take = [&] (const string& cookie, When when, int client) {
    auto op = lock(ClsLockType::EXCLUSIVE, cookie, 1);
    return run(op, when, client).rc;
  };
  int others = 0;
  auto other = [&] (When when, int client) {
    auto op = lock(ClsLockType::SHARED, std::to_string(others++), 100, "other");
    ASSERT_EQ(0, run(op, when, client).rc);
  };
  for (int i = 0; i < 5; ++i) {
    other({std::chrono::milliseconds(i), 2170ms, 17ms}, 1 + i % 2);
  }
  ASSERT_EQ(0, take("a", {5ms, 2249ms, 18ms}, 3));
  ASSERT_EQ(0, take("b", {3ms, 2192ms, 2163ms}, 0));
  auto held = assert_locked("b");
  ASSERT_EQ(0, run(held, {2192ms, 2201ms, 2195ms}, 0).rc);
  other({2212ms, 2249ms, 2230ms}, 1);
  ASSERT_EQ(-EBUSY, take("d", {2213ms, 2252ms, 2231ms}, 2));
  ASSERT_EQ(-EBUSY, run(held, {2229ms, 5150ms, 5149ms}, 0).rc);
  ASSERT_EQ(0, take("c", {2234ms, 5165ms, 5154ms}, 4));
  other({2246ms, 5179ms, 5160ms}, 1);
  ASSERT_EQ(-EBUSY, take("b", {5151ms, 5187ms, 5171ms}, 0));
  When last{2252ms, 5195ms, 5175ms};
  if (GetParam() == 3) {
    ASSERT_EQ(0, take("e", {5175ms, 8165ms, 8154ms}, 3));
    other({5180ms, 8179ms, 8160ms}, 1);
    ASSERT_EQ(-EBUSY, take("b", {8151ms, 8187ms, 8171ms}, 0));
    last = {2252ms, 8195ms, 8175ms};
  }
  WOp del;
  del.remove();
  ASSERT_EQ(0, run(del, last, 2).rc);
  EXPECT_EQ("", wrong());
}
INSTANTIATE_TEST_SUITE_P(Stalls, ClientOpsStalls, ::testing::Values(2, 3));

/// Some ops waited for long, and a reply is wrong. The search has to come to an end.
TEST_F(ClientOpsUnknowns, WrongReplyAfterALongWait)
{
  auto one = [&] (int locks, std::chrono::milliseconds waited, bool resent, int clocks) {
    SCOPED_TRACE(fmt::format("{} locks, {} s, resent {}, {} clocks", locks,
                             waited.count() / 1000, resent, clocks));
    start_with({});
    for (int i = 0; i < locks; ++i) {
      auto take = lock(ClsLockType::SHARED, "c" + std::to_string(i), 100);
      run(take, {1000ms + i * 5ms, 1000ms + waited, 940ms + waited + i * 5ms}, i);
    }
    if (resent) {
      // so this one of the same client may have been first
      auto other = lock(ClsLockType::EXCLUSIVE, "x", 1);
      EXPECT_EQ(-EBUSY, run(other, {1040ms, 1000ms + waited, 990ms + waited}).rc);
      burst[0].full_try = burst[0].passes_full = burst[0].ran_again = true;
    }
    cls_lock_get_info_op g;
    g.name = "l";
    ROp info;
    info.call("lock", "get_info", g);
    auto& r = run(info, {1050ms, 1200ms + waited, 1150ms + waited}, locks);
    EXPECT_EQ("", wrong());
    cls_lock_get_info_reply reply;
    auto p = r.outs[0].cbegin();
    decode(reply, p);
    EXPECT_EQ(locks, int(reply.lockers.size()));
    reply.lockers.erase(reply.lockers.begin());
    r.outs[0].clear();
    encode(reply, r.outs[0], 0);
    Checker checker(base, burst);
    for (int i = 0; i < clocks; ++i) {
      checker.clocks.push_back({true, i * 120ms, i * 120ms + 1ms});
    }
    EXPECT_FALSE(checker.check());
    EXPECT_FALSE(checker.undecided());
    return checker.steps;
  };
  EXPECT_LE(one(2, 38s, false, 1), 60000);
  EXPECT_LE(one(2, 30s, false, 2), 120000);
  EXPECT_LE(one(2, 30s, true, 1), 120000);
  EXPECT_LE(one(4, 30s, false, 1), 200000);
}

/// Many ops waited for long, and only a late pass can find what explains the
/// replies: two of them ran in the middle. Those before it must leave it enough.
TEST_F(ClientOpsUnknowns, StepsForALatePass)
{
  constexpr int writes = 8;
  start_with({});
  // What an unlock leaves tells when it ran: one is over by then, the other is not
  for (const char *name : {"one", "two"}) {
    const int seconds = name == string("one") ? 6 : 17;
    for (int i = 0; i < 3; ++i) {
      auto take = lock(ClsLockType::SHARED, string(1, 'r' + i), i ? seconds + i : 0, name);
      run(take, {600ms, 602ms, 601ms});
    }
  }
  EXPECT_EQ("", wrong());
  next_burst();
  auto first = unlock("r", "one"), second = unlock("r", "two");
  EXPECT_EQ(0, run(first, {2000ms, 38000ms, 8100ms}).rc);
  EXPECT_EQ(0, run(second, {2001ms, 38000ms, 19100ms}).rc);
  for (int i = 2; i < writes; ++i) {
    auto take = lock(ClsLockType::SHARED, "c" + std::to_string(i), 100);
    run(take, {2000ms + i * 1ms, 38000ms, 19200ms + i * 1ms}, i);
  }
  ROp read;
  read.getxattrs(nullptr, nullptr);
  run(read, {37900ms, 38010ms, 38005ms}, writes);
  for (int clocks : {1, 2}) {
    for (bool resent : {false, true}) {
      SCOPED_TRACE(fmt::format("resent {}, {} clocks", resent, clocks));
      auto ops = burst;
      if (resent) {
        ops[0].full_try = ops[0].passes_full = ops[0].ran_again = true;
        ops.back().client = 0;
        ops.back().rwordered = ops.back().passes_full = true;
      }
      Checker checker(base, ops);
      checker.patience = 5000;
      for (int i = 0; i < clocks; ++i) {
        checker.clocks.push_back({true, i * 120ms, i * 120ms + 1ms});
      }
      EXPECT_TRUE(checker.check()) << checker.undecided() << " " << checker.steps;
    }
  }
}

/// Who holds a lock stores when that is over, so an audit tells when it took it
class ClientOpsLockTimes : public ClientOpsUnknowns {
protected:
  using LockInfo = rados::cls::lock::lock_info_t;
  WOp a = lock(ClsLockType::SHARED, "a", 1), b = lock(ClsLockType::SHARED, "b", 1);
  WOp forever = lock(ClsLockType::SHARED, "f", 0), drop_a = unlock("a");
  static WOp break_lock(const string& cookie, int client) {
    cls_lock_break_op l;
    l.name = "l";
    l.locker = entity_name_t::CLIENT(100 + client);
    l.cookie = cookie;
    WOp op;
    op.call("lock", "break_lock", l);
    return op;
  }

  LockInfo stored() const {
    LockInfo info;
    auto bl = content().xattrs.at("lock.l");
    auto p = bl.cbegin();
    decode(info, p);
    return info;
  }
  static auto find(LockInfo& info, const string& cookie) {
    return std::ranges::find_if(info.lockers, [&] (auto& l) { return l.first.cookie == cookie; });
  }
  static testing::AssertionResult says(const string& why, const string& what) {
    return (why.find(what) != string::npos ? testing::AssertionSuccess()
                                           : testing::AssertionFailure()) << why;
  }
  /// What is wrong if this is stored
  string found(const LockInfo& info) {
    auto c = content();
    auto& bl = c.xattrs["lock.l"];
    bl.clear();
    encode(info, bl, CEPH_FEATURES_ALL);
    return wrong(c);
  }
};

TEST_F(ClientOpsLockTimes, KeptForTooLong)
{
  start_with({});
  run(a, {1000ms, 1010ms, 1005ms});
  const auto only_a = stored();
  // It was over when b came. The replies do not tell that: b may have run at 1900.
  run(b, {1900ms, 4000ms, 3500ms}, 1);
  auto now = stored();
  EXPECT_EQ(1u, now.lockers.size());
  EXPECT_EQ("", found(now));
  now.lockers.insert(only_a.lockers.begin(), only_a.lockers.end());
  EXPECT_TRUE(says(found(now), "but it left lock l of client.100 'a'"));

  // Nobody knows whether another client changed something. That matters only if it
  // can have taken this lock.
  auto other = write_op(0, "aaaa");
  fence(run(other, {1200ms, 1300ms, 1250ms}, 2));
  EXPECT_TRUE(says(found(now), "but it left lock l of client.100 'a'"));
  burst.pop_back();
  fence(run(a, {1200ms, 1300ms, 1250ms}));
  EXPECT_FALSE(says(found(now), "but it left"));

  // From an earlier burst, or without a time of its own
  start_with({});
  run(a, {1000ms, 1010ms, 1005ms});
  run(forever, {1011ms, 1020ms, 1015ms}, 2);
  EXPECT_EQ("", wrong());
  next_burst();
  run(b, {2500ms, 2510ms, 2505ms}, 1);
  now = stored();
  EXPECT_EQ(2u, now.lockers.size());
  EXPECT_EQ("", found(now));
  now.lockers.insert(only_a.lockers.begin(), only_a.lockers.end());
  EXPECT_TRUE(says(found(now), "but it left lock l of client.100 'a'"));

  // With a clock that is behind, b cannot have been earlier than the allowance
  // before it was sent, whatever it has stored
  start_with({});
  run(a, {790ms, 810ms, 800ms});
  const auto before = stored();
  EXPECT_EQ("", wrong());
  next_burst();
  osd_ahead = -250ms;
  run(b, {2250ms, 2260ms, 2255ms}, 1);
  osd_ahead = 0ms;
  now = stored();
  EXPECT_EQ(1u, now.lockers.size());
  EXPECT_EQ("", found(now));
  now.lockers.insert(before.lockers.begin(), before.lockers.end());
  EXPECT_TRUE(says(found(now), "but it left lock l of client.100 'a'"));
}

TEST_F(ClientOpsLockTimes, DroppedTooEarly)
{
  start_with({});
  run(a, {1000ms, 1010ms, 1005ms});
  run(b, {1200ms, 3000ms, 1300ms}, 1);
  auto now = stored();
  EXPECT_EQ(2u, now.lockers.size());
  EXPECT_EQ("", found(now));
  now.lockers.erase(find(now, "a"));
  EXPECT_TRUE(says(found(now), "nothing that ran after that has dropped it"));

  // It was given back
  start_with({});
  run(a, {1000ms, 1010ms, 1005ms});
  run(drop_a, {1100ms, 1110ms, 1105ms});
  run(b, {1200ms, 3000ms, 1300ms}, 1);
  EXPECT_EQ("", found(stored()));

  // From an earlier burst: b was sent before a was over, and the replies would
  // also be right if it had waited for that
  auto alone = lock(ClsLockType::EXCLUSIVE, "a", 1), next = lock(ClsLockType::EXCLUSIVE, "b", 1);
  start_with({});
  run(alone, {1000ms, 1010ms, 1005ms});
  EXPECT_EQ("", wrong());
  next_burst();
  EXPECT_EQ(0, run(next, {1100ms, 3000ms, 2100ms}, 1).rc);
  now = stored();
  EXPECT_EQ(1u, now.lockers.size());
  EXPECT_EQ("", found(now));
  now.lockers.begin()->second.expiration -= utime_t(0, 800000000);
  EXPECT_TRUE(says(found(now), "lock l of client.100 'a' from before the burst is not stored"));

  // One that has no end
  start_with({});
  run(forever, {1000ms, 1010ms, 1005ms}, 2);
  EXPECT_EQ("", wrong());
  next_burst();
  run(b, {9000ms, 9010ms, 9005ms}, 1);
  now = stored();
  EXPECT_EQ("", found(now));
  now.lockers.erase(find(now, "f"));
  EXPECT_TRUE(says(found(now), "It was to stay until it is given back"));
}

/// A holder can also go in other ways, or stay without a time
TEST_F(ClientOpsLockTimes, GoneForAnotherReason)
{
  auto broken = break_lock("a", 0);
  auto alone = lock(ClsLockType::EXCLUSIVE_EPHEMERAL, "a", 1);
  WOp remove, again = lock(ClsLockType::SHARED, "b", 1);
  remove.remove();
  for (bool earlier : {false, true}) {
    for (auto& [name, take, drop, client] : {
           std::tuple{"unlock", &a, &drop_a, 0}, {"break_lock", &a, &broken, 1},
           {"ephemeral", &alone, &drop_a, 0}, {"delete", &a, &remove, 1},
           {"unlock, no end", &forever, &drop_a, 0}}) {
      for (bool answered : {true, false}) {
        SCOPED_TRACE(fmt::format("{}{}{}", name, earlier ? " of an earlier burst" : "",
                                 answered ? "" : " unknown"));
        start_with({});
        run(*take, {1000ms, 1010ms, 1005ms});
        if (earlier) {
          EXPECT_EQ("", wrong());
          next_burst();
        }
        auto& r = run(*drop, {1020ms, 1030ms, 1025ms}, client);
        EXPECT_EQ(take == &forever ? -ENOENT : 0, r.rc);
        if (!answered) {
          fence(r);
        }
        EXPECT_EQ(0, run(again, {1040ms, 1050ms, 1045ms}, 2).rc);
        EXPECT_EQ(take == &forever ? 2u : 1u, stored().lockers.size());
        EXPECT_EQ("", wrong());
      }
    }
  }
}

TEST_F(ClientOpsLockTimes, LostRenewal)
{
  start_with({});
  run(a, {1000ms, 1010ms, 1005ms});
  run(b, {1490ms, 1510ms, 1500ms}, 1);
  const auto before = stored();
  run(a, {1100ms, 1700ms, 1600ms});
  EXPECT_EQ("", wrong());
  EXPECT_TRUE(says(found(before), "by what is stored that was at"));

  // So soon after the last one that the clocks can differ that much
  start_with({});
  run(a, {1000ms, 1010ms, 1005ms});
  const auto first = stored();
  EXPECT_EQ("", wrong());
  next_burst();
  run(a, {1100ms, 1110ms, 1105ms});
  EXPECT_EQ("", wrong());
  EXPECT_TRUE(says(found(first), "as before the burst"));

  // Nor can it be later than the reply
  auto late = stored();
  late.lockers.begin()->second.expiration += utime_t(2, 0);
  EXPECT_TRUE(says(found(late), "by what is stored that was at"));
}

TEST_F(ClientOpsLockTimes, OutOfOrder)
{
  start_with({});
  run(a, {1000ms, 9000ms, 1500ms});
  run(b, {1010ms, 9000ms, 1700ms}, 1);
  auto now = stored();
  EXPECT_EQ("", found(now));
  find(now, "b")->second.expiration -= utime_t(0, 400000000);   // the clock of another OSD
  EXPECT_EQ("", found(now));
  find(now, "b")->second.expiration -= utime_t(0, 200000000);
  EXPECT_TRUE(says(found(now), "but this later one at"));
}

/// The class looks at the clock twice. A lock that is over in between stays.
TEST_F(ClientOpsLockTimes, OverBetweenTwoLooksAtTheClock)
{
  for (int gap : {1, 12, 80, 280}) {
    SCOPED_TRACE(gap);
    start_with({});
    run(a, {1000ms, 1010ms, 1005ms});
    run(b, {1200ms, 3000ms, 2004ms}, 1);
    auto now = stored();
    EXPECT_EQ(2u, now.lockers.size());
    find(now, "b")->second.expiration += utime_t(0, gap * 1000000);
    EXPECT_EQ("", found(now));

    // Nobody knows whether this one ran, so the search has to look at what is stored
    const auto before = osd;
    auto other = write_op(0, "aaaa");
    fence(run(other, {2990ms, 3010ms, 3000ms}, 2));
    EXPECT_EQ("", found(now));
    osd = before;
    EXPECT_EQ("", found(now));
  }
}

/// If a client was blocklisted, its last call may have stored the time that is there,
/// or the one before it. To take it for that of the wrong one must do no harm.
TEST_F(ClientOpsLockTimes, StoredByOneOfTwo)
{
  auto hold = [&] (const char *name, const char *cookie, int seconds) {
    auto take = lock(ClsLockType::SHARED, cookie, seconds, name);
    EXPECT_EQ(0, run(take, {1000ms, 1002ms, 1001ms}).rc);
  };
  start_with({});
  hold("one", "r", 0);
  hold("one", "s", 3);
  hold("one", "t", 5);
  hold("two", "r", 0);
  hold("two", "s", 2);
  EXPECT_EQ("", wrong());
  next_burst();
  auto a1 = lock(ClsLockType::EXCLUSIVE, "a", 1), b1 = lock(ClsLockType::EXCLUSIVE, "b", 1);
  auto drop_b = unlock("b"), first = unlock("r", "one"), second = unlock("r", "two");
  EXPECT_EQ(0, run(a1, {1990ms, 3205ms, 2000ms}, 1).rc);        // this reply was lost
  EXPECT_EQ(0, run(second, {2000ms, 9000ms, 2005ms}).rc);
  EXPECT_EQ(0, run(b1, {3190ms, 3210ms, 3200ms}, 2).rc);
  EXPECT_EQ(0, run(drop_b, {3212ms, 3218ms, 3215ms}, 2).rc);
  auto& last = run(a1, {3206ms, 9000ms, 3250ms}, 1);
  EXPECT_EQ(0, last.rc);
  fence(last);
  EXPECT_EQ(0, run(first, {2001ms, 9000ms, 5000ms}).rc);
  EXPECT_EQ("", wrong());

  // The first of two failed, and the second one took the lock
  start_with({});
  auto b2 = lock(ClsLockType::EXCLUSIVE, "b", 2);
  run(b2, {1000ms, 1002ms, 1001ms});
  EXPECT_EQ("", wrong());
  next_burst();
  auto one = lock(ClsLockType::EXCLUSIVE, "a", 10), two = lock(ClsLockType::EXCLUSIVE, "a", 10);
  one.setxattr("x", bl("1"));
  two.setxattr("y", bl("2"));
  auto& failed = run(one, {2800ms, 4500ms, 2900ms}, 1);
  EXPECT_EQ(-EBUSY, failed.rc);
  fence(failed);
  auto& took = run(two, {2801ms, 4500ms, 3100ms}, 1);
  EXPECT_EQ(0, took.rc);
  fence(took);
  EXPECT_EQ("", wrong());
}

TEST_F(ClientOpsLockTimes, NextPrimaryHasAnEarlierClock)
{
  auto c = lock(ClsLockType::SHARED, "c", 1), a30 = lock(ClsLockType::SHARED, "a", 30);
  start_with({});
  osd_ahead = 200ms;
  run(a30, {990ms, 1040ms, 1000ms});
  osd_ahead = 0ms;
  run(b, {1030ms, 1110ms, 1100ms}, 1);
  run(c, {2130ms, 2150ms, 2140ms}, 2);
  EXPECT_EQ(2u, stored().lockers.size());
  EXPECT_EQ("", wrong());
}

/// What is stored tells a time of the clock of the OSD, and the replies one of the
/// clients. The clock of this OSD is known to be ahead.
TEST_F(ClientOpsLockTimes, TimesOfTwoClocks)
{
  auto lock_for = [] (const char *cookie, int seconds) {
    return lock(ClsLockType::SHARED, cookie, seconds);
  };
  auto p = lock_for("p", 1), q = lock_for("q", 2), x = lock_for("x", 30), z = lock_for("z", 30);
  auto drop_p = unlock("p"), other = write_op(0, "aaaa");
  cls_lock_get_info_op g;
  g.name = "l";
  ROp info;
  info.call("lock", "get_info", g);
  start_with({});
  osd_ahead = 250ms;
  run(p, {1049ms, 1051ms, 1050ms});                     // until 2300 by its clock
  run(q, {1499ms, 1501ms, 1500ms}, 1);                  // until 3750
  run(info, {1502ms, 1504ms, 1503ms}, 1);
  EXPECT_EQ("", wrong());
  EXPECT_TRUE(after.ahead.known);
  next_burst();
  run(x, {2000ms, 2002ms, 2001ms}, 2);
  run(other, {2003ms, 3000ms, 2004ms}, 3);              // has no time
  EXPECT_EQ(0, run(drop_p, {2006ms, 3000ms, 2007ms}).rc);
  run(z, {3001ms, 4000ms, 3900ms}, 4);
  EXPECT_EQ(2u, stored().lockers.size());
  EXPECT_EQ("", wrong());
}

/// Clients take and drop a lock that is over after a second or two. Whatever the OSD
/// did must be possible.
class ClientOpsLockHistories : public ClientOpsUnknowns {
protected:
  enum Style {
    waits,              ///< many ops wait for a long time: replies were lost, or the PG was busy
    polls,              ///< one waits, and the others try again and again
    moves,              ///< and the PG moves between OSDs whose clocks differ
    vanishes,           ///< many wait, and the object is deleted: no lock is left to tell a time
    styles
  };
  /// Returns what the clients saw
  string history(int seed, Style style, std::optional<ClsLockType> only = {});
  /// The same, but this client was blocklisted before its last write was answered
  bool fence_last_write(int client) {
    auto last = std::find_if(burst.rbegin(), burst.rend(), [&] (auto& r) {
      return r.client == client && r.may_write;
    });
    if (last == burst.rend()) {
      return false;
    }
    fence(*last);
    std::erase_if(burst, [client, start = last->start] (auto& r) {
      return r.client == client && r.start > start;
    });
    return true;
  }
  string line(const char *what, const string& cookie, When when, const Record& r) {
    return fmt::format("  [{},{}] at {}{} {} {} = {} v{}\n", when.sent.count(),
                       when.answered.count(), when.ran.count(),
                       osd_ahead == 0ms ? "" : fmt::format("{:+}", osd_ahead.count()), what,
                       cookie, r.rc, r.version);
  }
  static int from_env(const char *name, int otherwise) {
    const char *value = getenv(name);
    return value ? atoi(value) : otherwise;
  }
};

string ClientOpsLockHistories::history(int seed, Style style, std::optional<ClsLockType> only)
{
  cls_lock_get_info_op g;
  g.name = "l";
  ROp info;
  info.call("lock", "get_info", g);
  std::mt19937 rng(seed);
  auto pick = [&] (int from, int to) { return std::uniform_int_distribution(from, to)(rng); };
  auto pick_ms = [&] (int from, int to) { return std::chrono::milliseconds(pick(from, to)); };
  start_with({});
  errors = 0;
  osd_ahead = 0ms;
  string all;
  const auto type = only.value_or(seed % 4 > 1 ? ClsLockType::EXCLUSIVE : ClsLockType::SHARED);
  std::chrono::milliseconds now = 1000ms;
  std::map<int, std::chrono::milliseconds> last;        // a client's ops stay in order
  if (style == waits || style == vanishes) {
    const int writes = pick(3, 12);
    const bool stalls = seed % 2;
    std::chrono::milliseconds stalled = 0ms;
    int waiting = 0;
    for (int i = 0; i < writes; ) {
      if (stalls && !waiting && !pick(0, 3)) {
        stalled = now;
        now += pick_ms(1000, 20000);
        waiting = pick(1, 5);
      }
      now += waiting ? pick_ms(1, 50) : pick_ms(5, 300);
      const int client = pick(0, 2);
      const string cookie(1, 'a' + client * 2 + pick(0, 1));
      const int kind = pick(0, 9);
      const bool read = kind < 2;
      const auto ago = pick_ms(0, waiting ? (now - stalled).count() : 600);
      waiting -= !!waiting;
      const auto sent = std::max(last[client] + 1ms, now - ago);
      const auto answered = now + pick_ms(0, read ? 200 : 900);
      last[client] = sent;
      const When when{sent, answered, now};
      auto take = lock(type, cookie, 1);
      auto drop = unlock(cookie);
      auto& r = read ? run(info, when, client) : run(kind == 2 ? drop : take, when, client);
      all += line(read ? "info" : kind == 2 ? "unlock" : "lock", cookie, when, r);
      i += !read;
      if (style == vanishes && pick(0, 1)) {
        // The time of this one is as unknown, but it does not matter
        const int other = pick(3, 4);
        const When then{std::max(last[other] + 1ms, sent), answered, now};
        auto any = lock(ClsLockType::SHARED, string(1, 'a' + other), 100, "other");
        all += line("other", "", then, run(any, then, other));
        last[other] = then.sent;
      }
    }
    if (style == vanishes) {
      WOp del;
      del.remove();
      const When then{now, now + 1000ms, now + 1ms};
      all += line("delete", "", then, run(del, then, 5));
    }
    return all;
  }
  const std::chrono::milliseconds clocks[] = {
    style == moves ? pick_ms(-150, 150) : 0ms, style == moves ? pick_ms(-150, 150) : 0ms};
  const int ops = pick(4, 24);
  for (int i = 0; i < ops; ++i) {
    const int client = pick(0, 4);
    const string cookie(1, 'a' + client);
    auto sent = std::max(last[client] + 1ms, now - pick_ms(0, 20));
    now = std::max(now, sent) + pick_ms(1, 5);
    if (!i || !pick(0, 19)) {
      now += pick_ms(1500, i ? 5000 : 20000);
      if (pick(0, 1)) {
        osd_ahead = clocks[pick(0, 1)];
      }
    }
    // Many are answered at once, some a bit later
    const When when{sent, now + pick_ms(1, pick(0, 3) ? 20 : 300), now};
    last[client] = sent;
    const int kind = pick(0, 9);
    auto take = lock(type, cookie, pick(1, 2));
    auto drop = unlock(cookie);
    auto& r = kind < 2 ? run(info, when, client) : run(kind == 2 ? drop : take, when, client);
    all += line(kind < 2 ? "info" : kind == 2 ? "unlock" : "lock", cookie, when, r);
    now += pick_ms(5, 150);
  }
  return all;
}

TEST_F(ClientOpsLockHistories, AreAllPossible)
{
  // More of them: CLIENT_OPS_FIRST=<number> CLIENT_OPS_HISTORIES=<how many of each style>
  const int first = from_env("CLIENT_OPS_FIRST", 0);
  const int histories = from_env("CLIENT_OPS_HISTORIES", 40);
  auto check = [&] (int seed, Style style) {
    const auto all = history(seed, style);
    for (bool fenced : {false, true}) {
      if (fenced && !fence_last_write(seed % 3)) {
        break;
      }
      EXPECT_EQ("", wrong()) << "history " << seed << " style " << style
                             << (fenced ? " fenced" : "") << (undecided ? " undecided" : "")
                             << " after " << steps << " steps:\n" << all;
      EXPECT_FALSE(undecided);
    }
  };
  for (int style = 0; style < styles; ++style) {
    for (int seed = first; seed < first + histories; ++seed) {
      check(seed, Style(style));
    }
  }
  // These need a time in the middle of a long wait, or the times that are stored
  for (int seed : {3076, 3635, 22760, 26993, 400896, 523948}) {
    check(seed, waits);
  }
  // and these need several late locks among early ones
  for (int seed : {17821, 45525, 50149, 58861}) {
    check(seed, vanishes);
  }
}

TEST_F(ClientOpsUnknowns, DeleteBeforeItsLastCloneIsTrimmed)
{
  auto make = write_op(0, "aaaa"), change = write_op(0, "bb"), more = write_op(0, "cccc"),
    last = write_op(0, "dd");
  apply(make, SnapContext(1, {1}));
  apply(change, SnapContext(2, {2, 1}));
  ASSERT_EQ(1u, base.clones.size());
  base.remove_snap(2);
  const auto start = base;
  WOp del;
  del.remove();
  WOp guard;
  guard.assert_version(1);
  guard.write(0, bl("x"));
  ROp list;
  list.list_snaps(nullptr, nullptr);
  // With 1 step the OSD has the seq of the whiteout in memory
  for (auto [trimmed_after, steps] : {std::pair(0, 2), {1, 1}, {1, 2}, {2, 2}, {9, 2}}) {
    SCOPED_TRACE(fmt::format("trimmed after {} steps {}", trimmed_after, steps));
    start_with(start);
    int n = 0;
    auto step = [&] (WOp& op, std::chrono::milliseconds t, SnapContext snapc) {
      if (n++ == trimmed_after) {
        osd.finish_trim(steps);
      }
      EXPECT_EQ(0, run(op, {t, t + 5ms, t + 1ms}, 0, snapc).rc);
    };
    step(del, 0ms, SnapContext(2, {1}));
    // A whiteout has the version of the delete, and nothing has none
    EXPECT_EQ(trimmed_after ? -ERANGE : -EOVERFLOW, run(guard, {6ms, 7ms, 7ms}).rc);
    EXPECT_EQ("", wrong());
    step(more, 10ms, SnapContext());
    // and it kept the seq
    const bool clone = trimmed_after < steps;
    run(list, {16ms, 17ms, 17ms}, 0, {}, CEPH_SNAPDIR);
    EXPECT_EQ(clone ? 0u : 2u, osd.ss.seq);
    EXPECT_EQ("", wrong());
    step(last, 20ms, SnapContext(2, {1}));
    // so the last write makes no clone; else it does
    EXPECT_EQ(clone, osd.at_snap(1) != nullptr);
    EXPECT_EQ("", wrong(audit({1})));
    EXPECT_EQ(clone, after.at_snap(1) != nullptr);

    // Without the list only the audit tells, or a read at the snapshot
    std::erase_if(burst, [] (const Record& r) { return r.env.snap == CEPH_SNAPDIR; });
    EXPECT_EQ("", wrong(audit({1})));
    EXPECT_EQ(clone, after.at_snap(1) != nullptr);
    if (clone) {
      auto bad = audit({1});
      bad.content[1].data = bl("dddd");
      EXPECT_NE("", wrong(bad));
      bad.content[1] = content(nullptr);
      EXPECT_NE("", wrong(bad)) << "the list of clones has it";
    }
    ROp read;
    read.read(0, 0, nullptr, nullptr);
    auto& r = run(read, {30ms, 35ms, 31ms}, 0, {}, 1);
    EXPECT_EQ(clone ? 0 : -ENOENT, r.rc);
    EXPECT_EQ("", wrong(audit({1})));
    if (clone) {
      r.outs[0] = bl("dddd");
      EXPECT_NE("", wrong(audit({1})));
    }
  }
}

/// The last clone was seen to be gone. The seq of the next object is that of the
/// old one, if the OSD has it in memory, or 0.
TEST_F(ClientOpsUnknowns, SeqOfAnObjectThatWasTrimmed)
{
  auto make = write_op(0, "aaaa"), again = write_op(0, "bb"), more = write_op(2, "cc");
  WOp del;
  del.remove();
  auto list_with_seq = [&] (uint64_t seq) {
    auto a = audit();
    obj_list_snap_response_t list;
    auto p = a.snaps.outs[0].cbegin();
    list.decode(p);
    list.seq = seq;
    a.snaps.outs[0].clear();
    list.encode(a.snaps.outs[0]);
    return a;
  };
  run(make, {0ms, 1ms, 1ms});
  run(del, {2ms, 3ms, 3ms}, 0, SnapContext(5, {5}));
  ASSERT_EQ("", wrong(audit({5})));
  next_burst();
  for (auto w : {&base, &osd}) {
    ASSERT_TRUE(w->head.whiteout);
    w->remove_snap(5);
    w->reset_object();
  }
  const auto gone = base;
  for (bool forgets : {false, true}) {
    SCOPED_TRACE(forgets);
    const uint64_t seq = forgets ? 0 : 5;
    auto start = [&] {
      start_with(gone);
      if (forgets) {
        osd.finish_trim();
      }
    };
    start();
    EXPECT_EQ("", wrong());
    EXPECT_EQ(-ENOENT, run(del, {4ms, 9ms, 5ms}, 1, SnapContext(7, {7, 6})).rc);
    run(again, {4ms, 9ms, 6ms});
    run(more, {4ms, 9ms, 7ms});
    EXPECT_EQ(seq, osd.ss.seq);
    EXPECT_EQ("", wrong());
    EXPECT_EQ(seq, after.ss.seq);
    for (uint64_t other : {4, 6, 7}) {
      EXPECT_NE("", wrong(list_with_seq(other)));
    }
    // From then on it is known
    next_burst();
    EXPECT_EQ("", wrong());
    EXPECT_NE("", wrong(list_with_seq(5 - seq)));

    // A client that sends an older context finds out, too
    start();
    run(again, {4ms, 5ms, 5ms});
    run(more, {6ms, 7ms, 7ms}, 0, SnapContext(4, {4}));
    EXPECT_EQ(forgets, osd.at_snap(4) != nullptr);
    EXPECT_EQ("", wrong(audit({4})));
    EXPECT_EQ(forgets, after.at_snap(4) != nullptr);
  }

  // Only the trimming leaves it: not a delete when there is no clone
  start_with({});
  run(make, {0ms, 1ms, 1ms}, 0, SnapContext(5, {5}));
  run(del, {2ms, 3ms, 3ms}, 0, SnapContext(5, {5}));
  EXPECT_FALSE(osd.head.exists);
  run(again, {4ms, 5ms, 5ms});
  EXPECT_EQ("", wrong());
  EXPECT_NE("", wrong(list_with_seq(5)));
}

TEST(ClientOpsSame, OnlyWhatWasMadeUpMayDiffer)
{
  const utime_t t(ceph::real_clock::now()), other_t(t.to_real_time() + other_clock);
  auto value = [] (utime_t t, uint64_t version, uint64_t count, const string& tag) {
    return encoded(count, t, "key_" + std::to_string(version) + ".2", tag, uint32_t(7));
  };
  const string guess = value(t, 99, 41, "ABCD"),
    other = value(other_t, other_version(99), 41, "VUXW");
  const Slack slack{1s, 5s, 10, 3};
  auto fits = [&] (const string& real) {
    Learned learned;
    return same(guess, &other, real, slack, learned);
  };
  auto later = [&] (std::chrono::nanoseconds d) { return utime_t(t.to_real_time() + d); };
  EXPECT_TRUE(fits(guess));
  EXPECT_TRUE(fits(value(later(3s), 97, 41, "x/9+")));
  EXPECT_TRUE(fits(value(later(-1s), 102, 41, "ABCD")));       // longer
  EXPECT_FALSE(fits(value(later(6s), 99, 41, "ABCD")));
  EXPECT_FALSE(fits(value(later(-2s), 99, 41, "ABCD")));
  EXPECT_FALSE(fits(value(t, 103, 41, "ABCD")));
  EXPECT_FALSE(fits(value(t, 88, 41, "ABCD")));
  EXPECT_FALSE(fits(value(t, 99, 40, "ABCD")));
  EXPECT_FALSE(fits(value(t, 99, 41, "ABCDE")));
  EXPECT_FALSE(fits(value(t, 99, 41, "A_CD")));
  EXPECT_FALSE(fits(guess + "x"));
  EXPECT_FALSE(fits(guess.substr(0, guess.size() - 1)));
}

TEST(ClientOpsSame, OtherVersionsHaveTheSameOrder)
{
  vector<uint64_t> versions(130);
  std::iota(versions.begin(), versions.end(), 0);
  versions.insert(versions.end(), {989, 990, 998, 999, 1000, 1001, 1010, 1100, 9999, 10000});
  // The dot that follows in a key is before all digits
  auto name = [] (uint64_t v) { return std::to_string(v) + ".1"; };
  for (auto v : versions) {
    for (auto w : versions) {
      EXPECT_EQ(v < w, other_version(v) < other_version(w)) << v << " " << w;
      EXPECT_EQ(name(v) < name(w), name(other_version(v)) < name(other_version(w)))
        << v << " " << w;
      // A printed one also has it among those that a reply has told
      const string other = other_version_text(v) + ".1";
      EXPECT_EQ(name(v) < name(w), other < other_version_text(w) + ".1") << v << " " << w;
      if (v != w) {
        EXPECT_EQ(name(v) < name(w), other < name(w)) << v << " " << w;
      }
      EXPECT_NE(other, name(w));
    }
    EXPECT_NE(v, other_version(v));
  }
}

TEST(ClientOpsSame, PrintedVersions)
{
  // Of 46 bytes, so that the length before it looks like a dot, after a digit
  auto value = [] (const string& version) {
    return encoded(string("name1"), string(41, 'x') + "_" + version + ".2", uint32_t(7));
  };
  const string guess = value("12"), other = value(other_version_text(12));
  ASSERT_EQ("1.", guess.substr(8, 2));
  ASSERT_EQ("1/", other.substr(8, 2));
  const Slack slack{0s, 0s, 10, 90};
  auto fits = [&] (const string& real) {
    Learned learned;
    if (!same(guess, &other, real, slack, learned)) {
      return false;
    }
    auto fixed = learn(make_value(bl(guess), bl(other)), learned);
    if (real.size() == guess.size()) {
      EXPECT_FALSE(fixed->soft());
      EXPECT_EQ(real, fixed->bl.to_str());
    } else {
      // The lengths before it would change: it stays a guess, but only what was
      // learned fits from now on
      EXPECT_TRUE(fixed->soft());
      EXPECT_FALSE(same(guess, &other, guess, slack, learned));
      EXPECT_FALSE(same(guess, &other, value("3"), slack, learned));
    }
    EXPECT_TRUE(same(guess, &other, real, slack, learned));
    return true;
  };
  EXPECT_TRUE(fits(guess));
  EXPECT_TRUE(fits(value("13")));
  EXPECT_TRUE(fits(value("2")));
  EXPECT_TRUE(fits(value("102")));
  EXPECT_FALSE(fits(value("1")));
  EXPECT_FALSE(fits(value("103")));
  EXPECT_FALSE(fits(value("012")));
  EXPECT_FALSE(fits(value("02")));
  EXPECT_FALSE(fits(other));
  EXPECT_FALSE(fits(value("12x")));
  EXPECT_FALSE(fits(value("")));
}

TEST(ClientOpsSame, WhereItDiffers)
{
  auto where = [] (const string& guess, const string& other, const string& real) {
    Learned learned;
    size_t at = 0;
    EXPECT_FALSE(same(guess, &other, real, {}, learned, &at));
    return at;
  };
  // Not where the two runs of the model do
  EXPECT_EQ(9u, where("one two six", "ten two six", "one two sex"));
  EXPECT_EQ(11u, where("one two six", "ten two six", "one two six"));
  EXPECT_EQ(4u, where("v_123.1", "v_12300.1", "v_129.1"));
  EXPECT_EQ(7u, where("v_123.1", "v_12300.1", "v_123.1x"));

  auto says = [] (size_t at, const string& what) {
    return show_difference(bl("one two six"), bl("one two sex"), at).find(what) != string::npos;
  };
  EXPECT_TRUE(says(9, "first difference at 9"));
  EXPECT_TRUE(says(11, "no byte differs"));
}

TEST(ClientOpsSame, VersionsAsNumbers)
{
  // The last byte of 256 and 25600 is the same, and 99 and 9900 differ in both
  for (uint64_t version : {99, 256, 257, 64000}) {
    SCOPED_TRACE(version);
    auto value = [] (uint64_t v) { return encoded(uint8_t(9), v, uint64_t(41)); };
    const string guess = value(version), other = value(other_version(version));
    auto fits = [&] (const string& real) {
      Learned learned;
      return same(guess, &other, real, {0s, 0s, 6, 1}, learned);
    };
    EXPECT_TRUE(fits(guess));
    EXPECT_TRUE(fits(value(version - 6)));
    EXPECT_TRUE(fits(value(version + 1)));
    EXPECT_FALSE(fits(value(version - 7)));
    EXPECT_FALSE(fits(value(version + 2)));
    EXPECT_FALSE(fits(encoded(uint8_t(9), version, uint64_t(40))));
  }
}

TEST(ClientOpsSame, RandomBytesThatLookLikeDigits)
{
  // "6" and "600" could be a version
  const string random = "\x65\x65\x75\xe4\xa6\x46\xb1\x2d";
  string second = random;
  for (auto& c : second) {
    c ^= other_random;
  }
  ASSERT_EQ("00", second.substr(0, 2));
  for (string before : {"\xfe" "6", "\xfe" "0", "\xfe"}) {
    auto value = [&] (const string& random) { return before + random + encoded(41); };
    const string guess = value(random), other = value(second);
    Learned learned;
    EXPECT_TRUE(same(guess, &other, value("\xef\xbc\xae\x2b\x6e\xc4\x0d\x85"), {}, learned));
    EXPECT_FALSE(same(guess, &other, value(random), {}, learned)) << "it was another one";
  }
}

TEST(ClientOpsSame, PrintedTimes)
{
  const auto now = ceph::real_clock::now();
  auto value = [] (ceph::real_time t) {
    const uint64_t ns = t.time_since_epoch().count();
    return fmt::format("1_{:011}.{:09}/{:010}.{:06}_{:020}v2{:020}/", ns / 1000000000,
                       ns % 1000000000, ns / 1000000000, ns / 1000 % 1000000, UINT64_MAX - ns,
                       UINT64_MAX - ns) +
      encoded(ns, ns - 1);
  };
  const string guess = value(now), other = value(now + other_clock);
  const Slack slack{0s, 5s, 0, 0};
  Learned learned;
  EXPECT_TRUE(same(guess, &other, value(now + 3s), slack, learned));
  EXPECT_FALSE(same(guess, &other, value(now + 2s), slack, learned)) << "it was 3 s before";
  learned = {};
  EXPECT_FALSE(same(guess, &other, value(now + 6s), slack, learned));
}

TEST(ClientOpsSame, LearnedInsteadOfMadeUp)
{
  const utime_t t(ceph::real_clock::now()), other_t(t.to_real_time() + other_clock);
  auto v = make_value(bl(encoded(t, string("_17.1"), string("AAAA"))),
                      bl(encoded(other_t, string("_1700.1"), string("VVVV"))));
  const auto real = bl(encoded(utime_t(t.to_real_time() + 1s), string("_14.1"), string("/tag")));
  Learned learned;
  ASSERT_TRUE(same(v->bl, v->other, real, {0s, 2s, 5, 0}, learned));
  auto fixed = learn(v, learned);
  EXPECT_FALSE(fixed->soft());
  EXPECT_TRUE(fixed->bl.contents_equal(real));
  // Not all of it is known
  learned.strings.clear();
  auto partly = learn(v, learned);
  EXPECT_TRUE(partly->soft());
  EXPECT_TRUE(same(partly->bl, partly->other, real, {}, learned));
}

TEST(ClientOpsData, HardBytesNextToSoftOnes)
{
  Data d;
  d.write(0, make_value(bl("hard")));
  d.write(4, make_value(bl("AAAA"), bl("VVVV")));
  d.write(6, make_value(bl("hard")));
  auto other = [] (Data o) {
    o.replace_soft([] (const ValueRef& v) { return make_value(*v->other); });
    return std::optional(o.read(0, 10));
  };
  Learned learned;
  EXPECT_TRUE(same(d.read(0, 10), other(d), bl("hardxyhard"), {}, learned));
  learned = {};
  EXPECT_FALSE(same(d.read(0, 10), other(d), bl("hbrdxyhard"), {}, learned));
  const Data clone = d;
  d.adopt(bl("hardxyhard"));
  EXPECT_FALSE(d.any_soft());
  EXPECT_EQ("hardxyhard", d.read(0, 10).to_str());
  EXPECT_TRUE(clone.any_soft());
}

TEST(ClientOpsData, ExtentsAndHoles)
{
  Data d;
  d.write(0, make_value(bl("aaaaaaaa")));
  d.write(2, make_value(bl("bb")));
  d.zero(5, 1);
  EXPECT_EQ(string("aabba\0aa", 8), d.read(0, 8).to_str());
  d.truncate(3);
  EXPECT_EQ(string("aab\0\0", 5), d.read(0, 5).to_str());
  Data copy = d;
  copy.write(0, make_value(bl("c")));
  EXPECT_EQ("aab", d.read(0, 3).to_str());
  EXPECT_EQ("cab", copy.read(0, 3).to_str());
}
