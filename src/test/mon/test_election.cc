// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:nil -*-
// vim: ts=8 sw=2 sts=2 expandtab

#include "gmock/gmock.h"
#include "gtest/gtest.h"
#include <initializer_list>
#include <memory>
#include <filesystem>
#include "mon/ElectionLogic.h"
#include "mon/ConnectionTracker.h"
#include "mon/MonMap.h"
#include "mon/MonmapMonitor.h"
#include "messages/MMonProbe.h"
#include "mon/Monitor.h"
#include "mon/MonitorDBStore.h"
#include "msg/Messenger.h"
#include "common/dout.h"
#include "common/JSONFormatter.h"

#include "global/global_context.h"
#include "global/global_init.h"
#include "common/common_init.h"
#include "common/ceph_argparse.h"
#include "include/container_ios.h"

using namespace std;

#define dout_subsys ceph_subsys_test
#undef dout_prefix
#define dout_prefix _prefix(_dout, prefix_name(), timestep_count())
static ostream& _prefix(std::ostream *_dout, const char *prefix, int timesteps) {
  return *_dout << prefix << timesteps << " ";
}

const char* prefix_name() { return "test_election: "; }
int timestep_count() { return -1; }

int main(int argc, char **argv) {
  vector<const char*> args(argv, argv+argc);
  bool user_set_debug = false;
  for (auto& arg : args) {
    if (strncmp("--debug_mon", arg, 11) == 0) user_set_debug = true;
  }
  auto cct = global_init(NULL, args, CEPH_ENTITY_TYPE_CLIENT,
			 CODE_ENVIRONMENT_UTILITY,
			 CINIT_FLAG_NO_DEFAULT_CONFIG_FILE);
  common_init_finish(g_ceph_context);
  if (!user_set_debug) g_ceph_context->_conf.set_val("debug mon", "0/20");

  ::testing::InitGoogleTest(&argc, argv);
  return RUN_ALL_TESTS();
}

class ElectorPingTest : public ::testing::Test {
protected:
  std::string store_path;
  std::unique_ptr<MonitorDBStore> store;
  MonMap monmap;
  std::unique_ptr<Messenger> messenger;
  std::unique_ptr<Monitor> mon;
  std::unique_ptr<Elector> elector;

  void SetUp() override {
    char path[] = "/tmp/ceph-elector-ping-XXXXXX";
    ASSERT_NE(nullptr, mkdtemp(path));
    store_path = path;
    store = std::make_unique<MonitorDBStore>(store_path);
    std::ostringstream errors;
    ASSERT_EQ(0, store->create_and_open(errors)) << errors.str();

    entity_addr_t addr;
    ASSERT_TRUE(addr.parse("v2:127.0.0.1:3300"));
    entity_addrvec_t addrs;
    addrs.v.push_back(addr);
    monmap.add("a", addrs);
    ASSERT_TRUE(addr.parse("v2:127.0.0.1:3301"));
    addrs.v[0] = addr;
    monmap.add("b", addrs);

    messenger.reset(Messenger::create_client_messenger(
      g_ceph_context, "elector-ping-test"));
    mon = std::make_unique<Monitor>(
      g_ceph_context, "a", store.get(), messenger.get(), nullptr, &monmap);
    mon->rank = 0;
    messenger->add_dispatcher_head(mon.get());
    ASSERT_EQ(0, messenger->start());
    elector = std::make_unique<Elector>(mon.get(), MonMap::CONNECTIVITY);
    elector->peer_tracker.set_rank(0);
  }

  void TearDown() override {
    if (mon) {
      std::lock_guard lock(mon->lock);
      mon->timer.cancel_all_events();
    }
    if (messenger) {
      messenger->shutdown();
      messenger->wait();
    }
    elector.reset();
    mon.reset();
    messenger.reset();
    if (store) {
      store->close();
      store.reset();
    }
    if (!store_path.empty()) {
      std::filesystem::remove_all(store_path);
    }
  }

  void mark_dead(int peer) {
    elector->dead_pinging.insert(peer);
    elector->peer_acked_ping[peer] = ceph_clock_now() - utime_t(10, 0);
    elector->peer_tracker.report_dead_connection(peer, 10);
  }

  void probe_dead(int peer) {
    std::lock_guard lock(mon->lock);
    elector->dead_ping(peer);
  }

  bool is_dead(int peer) const {
    return elector->dead_pinging.count(peer);
  }

  bool peer_is_live(int peer) const {
    double score;
    int live_count;
    elector->peer_tracker.get_total_connection_score(peer, &score, &live_count);
    return live_count > 0;
  }

  utime_t last_sent(int peer) const {
    auto i = elector->peer_sent_ping.find(peer);
    return i == elector->peer_sent_ping.end() ? utime_t() : i->second;
  }
};

TEST_F(ElectorPingTest, RetryLostPingToDeadPeer) {
  mark_dead(1);
  EXPECT_TRUE(last_sent(1).is_zero());
  probe_dead(1);
  EXPECT_FALSE(last_sent(1).is_zero());
  EXPECT_TRUE(is_dead(1));
  EXPECT_FALSE(peer_is_live(1));

  auto previous = last_sent(1);
  probe_dead(1);
  EXPECT_GT(last_sent(1), previous);
  EXPECT_TRUE(is_dead(1));
  EXPECT_FALSE(peer_is_live(1));
}

TEST_F(ElectorPingTest, StopProbingRemovedPeer) {
  mark_dead(2);
  probe_dead(2);
  EXPECT_TRUE(last_sent(2).is_zero());
  EXPECT_FALSE(is_dead(2));
}

class MonProbeTest : public ElectorPingTest {
protected:
  using Result = Monitor::ProbeResult;

  auto make_reply(const MonMap& peer) {
    auto reply = ceph::make_message<MMonProbe>(
      peer.fsid, MMonProbe::OP_REPLY, "b", true, ceph_release());
    peer.encode(reply->monmap_bl, CEPH_FEATURES_ALL);
    return reply;
  }

  Result probe(const MonMap& peer, std::initializer_list<int32_t> quorum = {}) {
    auto reply = make_reply(peer);
    reply->quorum = quorum;
    return mon->update_monmap_from_probe(*reply);
  }

  void inject_map(const std::list<std::string>& members = {},
                  version_t first_committed = 0) {
    // Match the records written by ceph-mon --inject-monmap.
    monmap.epoch = 5;
    bufferlist injected, latest;
    monmap.encode(injected, CEPH_FEATURES_ALL);
    encode(version_t(monmap.epoch), latest);
    encode(injected, latest);
    auto t = std::make_shared<MonitorDBStore::Transaction>();
    t->put("monmap", monmap.epoch, injected);
    t->put("monmap", "latest", latest);
    t->put("monmap", "last_committed", monmap.epoch);
    if (first_committed) {
      t->put("monmap", "first_committed", first_committed);
    }
    store->apply_transaction(t);
    mon->prepare_initial_monmap(members);
    mon->monmon()->refresh(nullptr);
  }
};

TEST_F(MonProbeTest, RepeatedReply) {
  MonMap peer = monmap;
  peer.epoch = 5;
  mon->prepare_initial_monmap({"a", "c"});
  EXPECT_THAT(monmap.ranks, ::testing::UnorderedElementsAre("a", "c"));

  auto reply = make_reply(peer);
  reply->quorum = {0, 1};
  // Bump struct_v to simulate a compatible peer using another encoding.
  auto& struct_v = reply->monmap_bl.c_str()[0];
  ++struct_v;
  ASSERT_EQ(Result::bootstrap, mon->update_monmap_from_probe(*reply));
  EXPECT_EQ(peer.ranks, monmap.ranks);
  EXPECT_EQ(Result::proceed, mon->update_monmap_from_probe(*reply));
  reply->monmap_bl.clear();
  EXPECT_EQ(Result::ignore, mon->update_monmap_from_probe(*reply));

  // Another quorum peer may know fields the first peer omitted.
  ++peer.auth_epoch;
  peer.mon_info.at("b").time_added = ceph::real_clock::from_time_t(1);
  EXPECT_EQ(Result::proceed, probe(peer, {0, 1}));

  // A changed address matters even if the ranks match.
  auto addrs = peer.get_addrs("b");
  addrs.v.front().set_port(3310);
  peer.set_addrvec("b", addrs);
  ASSERT_EQ(Result::bootstrap, probe(peer, {0, 1}));
  EXPECT_EQ(addrs, monmap.get_addrs("b"));
}

TEST_F(MonProbeTest, QuorumCorrectsStaleRank) {
  MonMap stale = monmap;
  stale.epoch = 5;
  ASSERT_EQ(0, stale.set_rank("b", 0));
  MonMap current = stale;
  current.remove("a");

  // A former member can supply a stale rank, but cannot undo a correction.
  ASSERT_EQ(Result::bootstrap, probe(stale));
  ASSERT_EQ(Result::bootstrap, probe(current, {0}));
  EXPECT_EQ(Result::proceed, probe(stale));
  EXPECT_FALSE(monmap.contains("a"));

  // Interrupted full sync can restore the same stale map without the
  // injection record. Preserve its ranks until the quorum corrects them.
  monmap = stale;
  mon->prepare_initial_monmap({"a"});
  ASSERT_EQ(stale.ranks, monmap.ranks);
  ASSERT_EQ(Result::bootstrap, probe(current, {0}));
  EXPECT_FALSE(monmap.contains("a"));

  mon->has_ever_joined = true;
  EXPECT_EQ(Result::proceed, probe(stale, {0, 1}));
}

TEST_F(MonProbeTest, QuorumCorrectsElectionPolicy) {
  monmap.strategy = MonMap::DISALLOW;
  monmap.disallowed_leaders.insert("b");
  inject_map();
  MonMap peer = monmap;
  peer.disallowed_leaders.clear();
  ASSERT_EQ(Result::bootstrap, probe(peer, {1}));
  EXPECT_TRUE(monmap.disallowed_leaders.empty());

  peer.min_mon_release = ceph_release_t::reef;
  EXPECT_FALSE(monmap.equivalent_for_bootstrap(peer));
  peer = monmap;
  peer.optional_features = ceph::features::mon::FEATURE_PACIFIC;
  EXPECT_FALSE(monmap.equivalent_for_bootstrap(peer));
  peer = monmap;
  peer.tiebreaker_mon = "b";
  EXPECT_FALSE(monmap.equivalent_for_bootstrap(peer));
}

TEST_F(MonProbeTest, NewerMapSupersedesInjectedSeed) {
  monmap.remove("b");
  inject_map({"b", "c"});
  EXPECT_THAT(monmap.ranks, ::testing::UnorderedElementsAre("b", "c"));

  // Paxos or an election advanced the map before the first reply.
  MonMap peer = monmap;
  ++monmap.epoch;
  EXPECT_EQ(Result::ignore, probe(peer));
  peer.epoch = monmap.epoch;
  peer.remove("c");
  EXPECT_EQ(Result::proceed, probe(peer));
}

TEST_F(MonProbeTest, CorrectInjectedMapOnce) {
  monmap.strategy = MonMap::DISALLOW;
  inject_map();
  MonMap peer = monmap;
  peer.strategy = MonMap::CLASSIC;
  auto reply = make_reply(peer);
  reply->has_ever_joined = false;
  EXPECT_EQ(Result::proceed, mon->update_monmap_from_probe(*reply));
  ASSERT_EQ(Result::bootstrap, probe(peer));
  EXPECT_EQ(peer.strategy, monmap.strategy);
  peer.strategy = MonMap::DISALLOW;
  EXPECT_EQ(Result::proceed, probe(peer));
}

TEST_F(MonProbeTest, ConfirmInjectedMapWithHistory) {
  inject_map({}, 1);
  MonMap peer = monmap;
  --peer.epoch;
  EXPECT_EQ(Result::ignore, probe(peer, {0, 1}));

  // Even an identical reply confirms the injection.
  EXPECT_EQ(Result::proceed, probe(monmap, {0, 1}));
  peer.epoch = monmap.epoch;
  peer.remove("a");
  EXPECT_EQ(Result::proceed, probe(peer));
}

TEST_F(MonProbeTest, InjectAfterSyncBeforeJoining) {
  // Full sync stored e4, then --inject-monmap assigned e5 before on_active().
  monmap.epoch = 4;
  MonMap peer = monmap;
  bufferlist committed;
  monmap.encode(committed, CEPH_FEATURES_ALL);
  auto t = std::make_shared<MonitorDBStore::Transaction>();
  t->put("monmap", 4, committed);
  store->apply_transaction(t);
  inject_map({}, 1);

  MonMap stale = peer;
  --stale.epoch;
  EXPECT_EQ(Result::ignore, probe(stale, {0, 1}));
  MonMap conflicting = peer;
  conflicting.remove("a");
  EXPECT_EQ(Result::ignore, probe(conflicting, {0}));
  EXPECT_EQ(5u, store->get("monmap", "last_committed"));

  ++peer.auth_epoch; // retain the original committed bytes
  ASSERT_EQ(Result::bootstrap, probe(peer, {0, 1}));
  EXPECT_EQ(0u, monmap.auth_epoch);
  EXPECT_EQ(4u, mon->monmon()->get_last_committed());
  EXPECT_EQ(1u, mon->monmon()->get_first_committed());
  EXPECT_FALSE(store->exists("monmap", "latest"));
  EXPECT_FALSE(store->exists("monmap", 5));
  bufferlist restored;
  ASSERT_EQ(0, mon->monmon()->get_monmap(restored));
  EXPECT_TRUE(restored.contents_equal(committed));
}

TEST_F(MonProbeTest, InjectedEpochAheadOfQuorum) {
  inject_map();
  MonMap peer = monmap;
  --peer.epoch;
  EXPECT_EQ(Result::ignore, probe(peer));
  ASSERT_EQ(Result::bootstrap, probe(peer, {0, 1}));
  EXPECT_EQ(peer.epoch, monmap.epoch);

  // Restart after full sync has cleared the store but before its first chunk.
  ceph::JSONFormatter f(false);
  mon->sync_force(&f);
  std::set<std::string> prefixes{"monmap"};
  store->clear(prefixes);
  bufferlist backup;
  ASSERT_EQ(0, store->get("mon_sync", "latest_monmap", backup));
  monmap.decode(backup);
  ASSERT_EQ(peer.epoch, monmap.epoch);
  EXPECT_EQ(Result::proceed, probe(peer, {0, 1}));
  --peer.epoch;
  EXPECT_EQ(Result::ignore, probe(peer, {0, 1}));
}

class Owner;
struct Election {
  // Owner instances need to be shared between the electors map and messages that
  // capture them in lambdas. Using shared_ptr ensures Owner objects remain valid
  // even after being removed from the electors map, preventing dangling references
  // in captured lambdas.
  map<int, std::shared_ptr<Owner>> electors;
  map<int, set<int> > blocked_messages;
  int count;
  ElectionLogic::election_strategy election_strategy;
  int ping_interval;
  set<int> disallowed_leaders;

  vector< function<void()> > messages;
  int pending_election_messages;
  int timesteps_run = 0;
  int last_quorum_change = 0;
  int last_quorum_formed = -1;
  set<int> last_quorum_reported;
  int last_leader = -1;
  
  Election(int c, ElectionLogic::election_strategy es, int pingi=1, double tracker_halflife=5);
  ~Election() = default;
  // ElectionOwner interfaces
  int get_paxos_size() { return count; }
  const set<int>& get_disallowed_leaders() const { return disallowed_leaders; }
  void propose_to(int from, int to, epoch_t e, bufferlist& cbl);
  void defer_to(int from, int to, epoch_t e);
  void claim_victory(int from, int to, epoch_t e, const set<int>& members);
  void accept_victory(int from, int to, epoch_t e);
  void report_quorum(const set<int>& quorum);
  void queue_stable_message(int from, int to, function<void()> m);
  void queue_timeout_message(int from, int to, function<void()> m);
  void queue_stable_or_timeout(int from, int to,
			       function<void()> m, function<void()> t);
  void queue_election_message(int from, int to, function<void(bool)> m);

  // test runner interfaces
  int run_timesteps(int max);
  void start_one(int who);
  void start_all();
  bool election_stable() const;
  bool quorum_stable(int timesteps_stable) const;
  bool all_agree_on_leader() const;
  bool check_epoch_agreement() const;
  void block_messages(int from, int to);
  void block_bidirectional_messages(int a, int b);
  void unblock_messages(int from, int to);
  void unblock_bidirectional_messages(int a, int b);
  void add_disallowed_leader(int disallowed) { disallowed_leaders.insert(disallowed); }
  void remove_elector(int rank);
  const char* prefix_name() const { return "Election:      "; }
  int timestep_count() const { return timesteps_run; }
};
struct Owner : public ElectionOwner, RankProvider {
  Election *parent;
  int rank;
  epoch_t persisted_epoch;
  bool ever_joined;
  ConnectionTracker peer_tracker;
  ElectionLogic logic;
  set<int> quorum;
  int victory_accepters;
  int timer_steps; // timesteps until we trigger timeout
  bool timer_election; // the timeout is for normal election, or victory
  bool rank_deleted = false;
  string prefix_str;
  set<int> stretch_marked_down_mons;
  int tiebreaker_mon_rank;
 Owner(int r, ElectionLogic::election_strategy es, double tracker_halflife,
       Election *p) : parent(p), rank(r), persisted_epoch(0),
    ever_joined(false),
    peer_tracker(this, rank, tracker_halflife, 5, g_ceph_context),
    logic(this, es, &peer_tracker, 0.0005, g_ceph_context),
    victory_accepters(0),
    timer_steps(-1), timer_election(true) {
    std::stringstream str;
    str << "Owner" << rank << "        ";
    prefix_str = str.str();
  }
    
  // in-memory store: just save to variable
  void persist_epoch(epoch_t e) { persisted_epoch = e; }
  // in-memory store: just return variable
  epoch_t read_persisted_epoch() const { return persisted_epoch; }
  // in-memory store: don't need to validate
  void validate_store() { return; }
  // don't need to do anything with our state right now
  void notify_bump_epoch() {}
  void notify_rank_removed(int removed_rank) {
    ldout(g_ceph_context, 1) << "removed_rank: " << removed_rank << dendl;
    ldout(g_ceph_context, 1) << "rank before: " << rank << dendl;
    if (removed_rank < rank) {
      --rank;
    }
    peer_tracker.notify_rank_removed(removed_rank, rank);
    ldout(g_ceph_context, 1) << "rank after: " << rank << dendl;
  }
  void notify_deleted() { rank_deleted = true; rank = -1; cancel_timer(); }
  // pass back to ElectionLogic; we don't need this redirect ourselves
  void trigger_new_election() {     ceph_assert (!rank_deleted); logic.start(); }
  int get_my_rank() const { return rank; }
  // we don't need to persist scores as we don't reset and lose memory state
  void persist_connectivity_scores() {}
  void propose_to_peers(epoch_t e, bufferlist& bl) {
    ceph_assert (!rank_deleted);
    for (int i = 0; i < parent->get_paxos_size(); ++i) {
      if (i == rank) continue;
      parent->propose_to(rank, i, e, bl);
    }
  }
  void reset_election() {
    ceph_assert (!rank_deleted);
    _start();
    logic.start();
  }
  bool ever_participated() const { return ever_joined; }
  unsigned paxos_size() const { return parent->get_paxos_size(); }
  const set<int>& get_disallowed_leaders() const {
    return parent->get_disallowed_leaders();
  }
  void cancel_timer() {
    timer_steps = -1;
  }
  void reset_timer(int steps) {
    cancel_timer();
    timer_steps = 3 + steps; // FIXME? magic number, current step + roundtrip
    timer_election = true;
  }
  void start_victory_timer() {
    cancel_timer();
    timer_election = false;
    timer_steps = 3; // FIXME? current step + roundtrip
  }
  void _start() {
    reset_timer(0);
    quorum.clear();
  }
  void _defer_to(int who) {
    ceph_assert (!rank_deleted);
    parent->defer_to(rank, who, logic.get_epoch());
    reset_timer(0); // wtf does changing this 0->1 cause breakage?
  }
  void message_victory(const std::set<int>& members) {
    ceph_assert (!rank_deleted);
    for (auto i : members) {
      if (i == rank) continue;
      parent->claim_victory(rank, i, logic.get_epoch(), members);
    }
    start_victory_timer();
    quorum = members;
    victory_accepters = 1;
  }
  bool is_stretch_marked_down_mons(int rank) const {
    for (auto& i : stretch_marked_down_mons) {
      if (i == rank) {
        return true;
      }
    }
    return false;
  }
  bool is_tiebreaker(int rank) const
  {
    return tiebreaker_mon_rank == rank;
  }
  bool is_current_member(int r) const { return quorum.count(r) != 0; }
  void receive_propose(int from, epoch_t e, std::shared_ptr<ConnectionTracker> oct) {
    if (rank_deleted) return;
    logic.receive_propose(from, e, oct.get());
  }
  void receive_ack(int from, epoch_t e) {
    if (rank_deleted) return;
    if (e < logic.get_epoch())
      return;
    logic.receive_ack(from, e);
  }
  void receive_victory_claim(int from, epoch_t e, const set<int>& members) {
    if (rank_deleted) return;
    if (e < logic.get_epoch())
      return;
    if (logic.receive_victory_claim(from, e)) {
      quorum = members;
      cancel_timer();
      parent->accept_victory(rank, from, e);
    }
  }
  void receive_victory_ack(int from, epoch_t e) {
    if (rank_deleted) return;
    if (e < logic.get_epoch())
      return;
    ++victory_accepters;
    if (victory_accepters == static_cast<int>(quorum.size())) {
      cancel_timer();
      parent->report_quorum(quorum);
    }
  }
  void receive_scores(bufferlist bl) {
    ConnectionTracker oct(bl, g_ceph_context);
    peer_tracker.receive_peer_report(oct);
    ldout(g_ceph_context, 10) << "received scores " << oct << dendl;
  }
  void receive_ping(int from_rank, bufferlist bl) {
    ldout(g_ceph_context, 6) << "receive ping from " << from_rank << dendl;
    peer_tracker.report_live_connection(from_rank, parent->ping_interval);
    receive_scores(bl);
  }
  void receive_ping_timeout(int from_rank) {
    ldout(g_ceph_context, 6) << "timeout ping from " << from_rank << dendl;
    peer_tracker.report_dead_connection(from_rank, parent->ping_interval);
  }
  void election_timeout() {
    ldout(g_ceph_context, 2) << "election epoch " << logic.get_epoch()
	 << " timed out for " << rank
	 << ", electing me:" << logic.electing_me
	 << ", acked_me:" << logic.acked_me << dendl;
    ceph_assert (!rank_deleted);
    logic.end_election_period();
  }
  void victory_timeout() {
    ldout(g_ceph_context, 2) << "victory epoch " << logic.get_epoch()
	 << " timed out for " << rank
	 << ", electing me:" << logic.electing_me
	 << ", acked_me:" << logic.acked_me << dendl;
    ceph_assert (!rank_deleted);
    reset_election();
  }
  void encode_scores(bufferlist& bl) {
    encode(peer_tracker, bl);
  }
  void send_pings() {
    ceph_assert (!rank_deleted);
    if (!parent->ping_interval ||
	parent->timesteps_run % parent->ping_interval != 0) {
      return;
    }

    bufferlist bl;
    encode_scores(bl);
    for (int i = 0; i < parent->get_paxos_size(); ++i) {
      if (i == rank)
	continue;
      auto o = parent->electors.at(i);
      parent->queue_stable_or_timeout(rank, i,
				      [o, r=rank, bl] { o->receive_ping(r, bl); },
				      [o, r=rank] { o->receive_ping_timeout(r); }
				      );
    }
  }
  void notify_timestep() {
    ceph_assert (!rank_deleted);
    assert(timer_steps != 0);
    if (timer_steps > 0) {
      --timer_steps;
    }
    if (timer_steps == 0) {
      if (timer_election) {
	election_timeout();
      } else {
	victory_timeout();
      }
    }
    send_pings();
  }
  const char *prefix_name() const {
    return prefix_str.c_str();
  }
  int timestep_count() const { return parent->timesteps_run; }
};

Election::Election(int c, ElectionLogic::election_strategy es, int pingi,
		   double tracker_halflife) : count(c), election_strategy(es), ping_interval(pingi),
  pending_election_messages(0), timesteps_run(0), last_quorum_change(0), last_quorum_formed(-1)
{
  for (int i = 0; i < count; ++i) {
    electors[i] = std::make_shared<Owner>(i, election_strategy, tracker_halflife, this);
  }
}

void Election::queue_stable_message(int from, int to, function<void()> m)
{
  if (!blocked_messages[from].count(to)) {
    messages.push_back(m);
  }
}

void Election::queue_election_message(int from, int to, function<void(bool)> m)
{
  if (last_quorum_reported.count(from)) {
    last_quorum_change = timesteps_run;
    last_quorum_reported.clear();
    last_leader = -1;
  }
  const bool blocked = blocked_messages[from].count(to);
  if (blocked) {
    return m(true);
  } else {
    bufferlist bl;
    electors[from]->encode_scores(bl);
    messages.push_back([this,m,o=electors.at(to),bl] {
	--this->pending_election_messages;
	o->receive_scores(bl);
	m(false);
      });
    ++pending_election_messages;
  }
}

void Election::queue_timeout_message(int from, int to, function<void()> m)
{
  ceph_assert(blocked_messages[from].count(to));
  messages.push_back(m);
}

void Election::queue_stable_or_timeout(int from, int to,
				       function<void()> m, function<void()> t)
{
  if (blocked_messages[from].count(to)) {
    queue_timeout_message(from, to, t);
  } else {
    queue_stable_message(from, to, m);
  }
}

void Election::defer_to(int from, int to, epoch_t e)
{
  queue_election_message(from, to, [o=electors.at(to), from, e](bool blocked) {
    if (!blocked) {
      o->receive_ack(from, e);
    }
  });
}

void Election::propose_to(int from, int to, epoch_t e, bufferlist& cbl)
{
  // use shared_ptr, because std::function requires that the callable is copy
  // constructible.
  std::shared_ptr<ConnectionTracker> oct;
  if (cbl.length()) {
    oct = std::make_shared<ConnectionTracker>(cbl, g_ceph_context);
  }
  queue_election_message(from, to, [o=electors.at(to), from, e, oct=std::move(oct)](bool blocked) mutable {
      if (!blocked) {
	o->receive_propose(from, e, std::move(oct));
      }
    });
}

void Election::claim_victory(int from, int to, epoch_t e, const set<int>& members)
{
  queue_election_message(from, to, [o=electors.at(to), from, e, members](bool blocked) {
    if (!blocked) {
      o->receive_victory_claim(from, e, members);
    }
  });
}

void Election::accept_victory(int from, int to, epoch_t e)
{
  queue_election_message(from, to, [o=electors.at(to), from, e](bool blocked) {
    if (!blocked) {
      o->receive_victory_ack(from, e);
    }
  });
}

void Election::report_quorum(const set<int>& quorum)
{
  for (int i : quorum) {
    electors[i]->ever_joined = true;
  }
  last_quorum_formed = last_quorum_change = timesteps_run;
  last_quorum_reported = quorum;
  last_leader = electors[*(quorum.begin())]->logic.get_election_winner();
}

int Election::run_timesteps(int max)
{
  vector< function<void()> > current_m;
  int steps = 0;
  for (; (!max || steps < max) && // we have timesteps left AND ONE OF
	 (pending_election_messages || // there are messages pending.
	  !election_stable()); // somebody's not happy and will act in future
       ++steps) {
    current_m.clear();
    current_m.swap(messages);
    ++timesteps_run;
    for (auto& m : current_m) {
      m();
    }
    for (auto& o : electors) {
      o.second->notify_timestep();
    }
  }

  return steps;
}

void Election::start_one(int who)
{
  assert(who < static_cast<int>(electors.size()));
  electors[who]->logic.start();
}

void Election::start_all() {
  for (auto& e : electors) {
    e.second->logic.start();
  }
}

bool Election::election_stable() const
{
  // see if anybody has a timer running
  for (auto& i : electors) {
    if (i.second->timer_steps != -1) {
      ldout(g_ceph_context, 30) << "rank " << i.first << " has timer value " << i.second->timer_steps << dendl;
      return false;
    }
  }
  return (pending_election_messages == 0);
}

bool Election::quorum_stable(int timesteps_stable) const
{
  ldout(g_ceph_context, 1) << "quorum_stable? last formed:" << last_quorum_formed
			    << ", last changed " << last_quorum_change
			    << ", last reported members " << last_quorum_reported << dendl;
  if (last_quorum_reported.empty()) {
    return false;
  }
  if (last_quorum_formed < last_quorum_change) {
    return false;
  }
  for (auto i : last_quorum_reported) {
    if (electors.find(i)->second->timer_steps != -1) {
      return false;
    }
  }
  if (timesteps_run - timesteps_stable > last_quorum_change)
    return true;
  return election_stable();
}

bool Election::all_agree_on_leader() const
{
  int leader = electors.find(0)->second->logic.get_election_winner();
  ldout(g_ceph_context, 10) << "all_agree_on_leader on " << leader << dendl;
  for (auto& i: electors) {
    if (leader != i.second->logic.get_election_winner()) {
      ldout(g_ceph_context, 10) << "rank " << i.first << " has different leader "
				<< i.second->logic.get_election_winner() << dendl;
      return false;
    }
  }
  if (disallowed_leaders.count(leader)) {
    ldout(g_ceph_context, 10) << "that leader is disallowed! member of "
			      << disallowed_leaders << dendl;
    return false;
  }
  return true;
}

bool Election::check_epoch_agreement() const
{
  epoch_t epoch = electors.find(0)->second->logic.get_epoch();
  for (auto& i : electors) {
    if (epoch != i.second->logic.get_epoch()) {
      return false;
    }
  }
  return true;
}

void Election::block_messages(int from, int to)
{
  blocked_messages[from].insert(to);
}
void Election::block_bidirectional_messages(int a, int b)
{
  block_messages(a, b);
  block_messages(b, a);
}
void Election::unblock_messages(int from, int to)
{
  blocked_messages[from].erase(to);
}
void Election::unblock_bidirectional_messages(int a, int b)
{
  unblock_messages(a, b);
  unblock_messages(b, a);
}

void Election::remove_elector(int rank)
{
  for (auto ei = electors.begin(); ei != electors.end(); ) {
    if (ei->first == rank) {
      ei->second->notify_deleted();
      electors.erase(ei++);
      continue;
    }
    ei->second->notify_rank_removed(rank);
    if (ei->first > rank) {
      electors[ei->first - 1] = std::move(ei->second);
      electors.erase(ei++);
      continue;
    }
    ++ei;
  }
  for (auto bi = blocked_messages.begin(); bi != blocked_messages.end(); ) {
    if (bi->first == rank) {
      blocked_messages.erase(bi++);
      continue;
    }
    bi->second.erase(rank);
    for (auto i = bi->second.upper_bound(rank);
	 i != bi->second.end();) {
      bi->second.insert(*i - 1);
      bi->second.erase(*(i++));
    }
    ++bi;
  }
  --count;
}

void single_startup_election_completes(ElectionLogic::election_strategy strategy)
{
  for (int starter = 0; starter < 5; ++starter) {
    Election election(5, strategy);
    election.start_one(starter);
    // This test is not actually legit since you should start
    // all the ElectionLogics, but it seems to work
    int steps = election.run_timesteps(0);
    ldout(g_ceph_context, 1) << "ran in " << steps << " timesteps" << dendl;
    ASSERT_TRUE(election.election_stable());
    ASSERT_TRUE(election.quorum_stable(6)); // double the timer_steps we use
    ASSERT_TRUE(election.all_agree_on_leader());
    ASSERT_TRUE(election.check_epoch_agreement());
  }
}

void everybody_starts_completes(ElectionLogic::election_strategy strategy)
{
  Election election(5, strategy);
  election.start_all();
  int steps = election.run_timesteps(0);
  ldout(g_ceph_context, 1) << "ran in " << steps << " timesteps" << dendl;
  ASSERT_TRUE(election.election_stable());
  ASSERT_TRUE(election.quorum_stable(6)); // double the timer_steps we use
  ASSERT_TRUE(election.all_agree_on_leader());
  ASSERT_TRUE(election.check_epoch_agreement());
}

void blocked_connection_continues_election(ElectionLogic::election_strategy strategy)
{
  Election election(5, strategy);
  election.block_bidirectional_messages(0, 1);
  election.start_all();
  int steps = election.run_timesteps(100);
  ldout(g_ceph_context, 1) << "ran in " << steps << " timesteps" << dendl;
  // This is a failure mode!
  ASSERT_FALSE(election.election_stable());
  ASSERT_FALSE(election.quorum_stable(6)); // double the timer_steps we use
  election.unblock_bidirectional_messages(0, 1);
  steps = election.run_timesteps(100);
  ldout(g_ceph_context, 1) << "ran in " << steps << " timesteps" << dendl;
  ASSERT_TRUE(election.election_stable());
  ASSERT_TRUE(election.quorum_stable(6)); // double the timer_steps we use
  ASSERT_TRUE(election.all_agree_on_leader());
  ASSERT_TRUE(election.check_epoch_agreement());
}

void blocked_connection_converges_election(ElectionLogic::election_strategy strategy)
{
  Election election(5, strategy);
  election.block_bidirectional_messages(0, 1);
  election.start_all();
  int steps = election.run_timesteps(100);
  ldout(g_ceph_context, 1) << "ran in " << steps << " timesteps" << dendl;
  ASSERT_TRUE(election.election_stable());
  ASSERT_TRUE(election.all_agree_on_leader());
  ASSERT_TRUE(election.check_epoch_agreement());
  election.unblock_bidirectional_messages(0, 1);
  steps = election.run_timesteps(100);
  ldout(g_ceph_context, 1) << "ran in " << steps << " timesteps" << dendl;
  ASSERT_TRUE(election.election_stable());
  ASSERT_TRUE(election.all_agree_on_leader());
  ASSERT_TRUE(election.check_epoch_agreement());
}

void disallowed_doesnt_win(ElectionLogic::election_strategy strategy)
{
  int MON_COUNT = 5;
  for (int i = 0; i < MON_COUNT - 1; ++i) {
    Election election(MON_COUNT, strategy);
    for (int j = 0; j <= i; ++j) {
      election.add_disallowed_leader(j);
    }
    election.start_all();
    int steps = election.run_timesteps(0);
    ldout(g_ceph_context, 1) << "ran in " << steps << " timesteps" << dendl;
    ASSERT_TRUE(election.election_stable());
    ASSERT_TRUE(election.quorum_stable(6)); // double the timer_steps we use
    ASSERT_TRUE(election.all_agree_on_leader());
    ASSERT_TRUE(election.check_epoch_agreement());
    int leader = election.electors[0]->logic.get_election_winner();
    for (int j = 0; j <= i; ++j) {
      ASSERT_NE(j, leader);
    }
  }
  for (int i = MON_COUNT - 1; i > 0; --i) {
    Election election(MON_COUNT, strategy);
    for (int j = i; j <= MON_COUNT - 1; ++j) {
      election.add_disallowed_leader(j);
    }
    election.start_all();
    int steps = election.run_timesteps(0);
    ldout(g_ceph_context, 1) << "ran in " << steps << " timesteps" << dendl;
    ASSERT_TRUE(election.election_stable());
    ASSERT_TRUE(election.quorum_stable(6)); // double the timer_steps we use
    ASSERT_TRUE(election.all_agree_on_leader());
    ASSERT_TRUE(election.check_epoch_agreement());
    int leader = election.electors[0]->logic.get_election_winner();
    for (int j = i; j < MON_COUNT; ++j) {
      ASSERT_NE(j, leader);
    }
  }
}

void converges_after_flapping(ElectionLogic::election_strategy strategy)
{
  Election election(5, strategy);
  auto block_cons = [&] {
    auto& e = election;
  // leave 4 connected to both sides so it will trigger but not trivially win
    e.block_bidirectional_messages(0, 2);
    e.block_bidirectional_messages(0, 3);
    e.block_bidirectional_messages(1, 2);
    e.block_bidirectional_messages(1, 3);
  };
  auto unblock_cons = [&] {
    auto& e = election;
    e.unblock_bidirectional_messages(0, 2);
    e.unblock_bidirectional_messages(0, 3);
    e.unblock_bidirectional_messages(1, 2);
    e.unblock_bidirectional_messages(1, 3);
  };
  block_cons();
  election.start_all();
  for (int i = 0; i < 5; ++i) {
    election.run_timesteps(5);
    unblock_cons();
    election.run_timesteps(5);
    block_cons();
  }
  unblock_cons();
  election.run_timesteps(100);
  ASSERT_TRUE(election.election_stable());
  ASSERT_TRUE(election.quorum_stable(6)); // double the timer_steps we use
  ASSERT_TRUE(election.all_agree_on_leader());
  ASSERT_TRUE(election.check_epoch_agreement());
}

void converges_while_flapping(ElectionLogic::election_strategy strategy)
{
  Election election(5, strategy);
  auto block_cons = [&] {
    auto& e = election;
  // leave 4 connected to both sides so it will trigger but not trivially win
    e.block_bidirectional_messages(0, 2);
    e.block_bidirectional_messages(0, 3);
    e.block_bidirectional_messages(1, 2);
    e.block_bidirectional_messages(1, 3);
  };
  auto unblock_cons = [&] {
    auto& e = election;
    e.unblock_bidirectional_messages(0, 2);
    e.unblock_bidirectional_messages(0, 3);
    e.unblock_bidirectional_messages(1, 2);
    e.unblock_bidirectional_messages(1, 3);
  };
  block_cons();
  election.start_all();
  for (int i = 0; i < 5; ++i) {
    election.run_timesteps(10);
    ASSERT_TRUE(election.quorum_stable(6));
    unblock_cons();
    election.run_timesteps(5);
    block_cons();
    ASSERT_TRUE(election.election_stable());
    ASSERT_TRUE(election.all_agree_on_leader());
    ASSERT_TRUE(election.check_epoch_agreement());
  }
  unblock_cons();
  election.run_timesteps(100);
  ASSERT_TRUE(election.election_stable());
  ASSERT_TRUE(election.quorum_stable(6));
  ASSERT_TRUE(election.all_agree_on_leader());
  ASSERT_TRUE(election.check_epoch_agreement());
}

void netsplit_with_disallowed_tiebreaker_converges(ElectionLogic::election_strategy strategy)
{
  Election election(5, strategy);
  election.add_disallowed_leader(4);
  auto netsplit = [&] {
    auto& e = election;
    e.block_bidirectional_messages(0, 2);
    e.block_bidirectional_messages(0, 3);
    e.block_bidirectional_messages(1, 2);
    e.block_bidirectional_messages(1, 3);
  };
  auto unsplit = [&] {
    auto& e = election;
    e.unblock_bidirectional_messages(0, 2);
    e.unblock_bidirectional_messages(0, 3);
    e.unblock_bidirectional_messages(1, 2);
    e.unblock_bidirectional_messages(1, 3);
  };
  // hmm, we don't have timeouts to call elections automatically yet
  auto call_elections = [&] {
    for (auto& i : election.electors) {
      i.second->trigger_new_election();
    }
  };
  // turn everybody on, run happy for a while
  election.start_all();
  election.run_timesteps(0);
  ASSERT_TRUE(election.election_stable());
  ASSERT_TRUE(election.quorum_stable(6));
  ASSERT_TRUE(election.all_agree_on_leader());
  ASSERT_TRUE(election.check_epoch_agreement());
  int starting_leader = election.last_leader;
  // do some netsplits, but leave disallowed tiebreaker alive
  for (int i = 0; i < 5; ++i) {
    netsplit();
    call_elections();
    election.run_timesteps(15); // tests fail when I run 10 because 0 and 1 time out on same timestamp for some reason, why?
    // this ASSERT_EQ only holds while we bias for ranks
    ASSERT_EQ(starting_leader, election.last_leader);
    ASSERT_TRUE(election.quorum_stable(6));
    ASSERT_FALSE(election.election_stable());
    unsplit();
    call_elections();
    election.run_timesteps(10);
    ASSERT_EQ(starting_leader, election.last_leader);
    ASSERT_TRUE(election.quorum_stable(6));
    ASSERT_TRUE(election.election_stable());
    ASSERT_TRUE(election.all_agree_on_leader());
    ASSERT_TRUE(election.check_epoch_agreement());
  }

  // now disconnect the tiebreaker and make sure nobody can win
  int presplit_quorum_time = election.last_quorum_formed;
  netsplit();
  election.block_bidirectional_messages(4, 0);
  election.block_bidirectional_messages(4, 1);
  election.block_bidirectional_messages(4, 2);
  election.block_bidirectional_messages(4, 3);
  call_elections();
  election.run_timesteps(100);
  ASSERT_EQ(election.last_quorum_formed, presplit_quorum_time);

  // now let in the previously-losing side
  election.unblock_bidirectional_messages(4, 2);
  election.unblock_bidirectional_messages(4, 3);
  call_elections();
  election.run_timesteps(100);
  ASSERT_TRUE(election.quorum_stable(50));
  ASSERT_FALSE(election.election_stable());

  // now reconnect everybody
  unsplit();
  election.unblock_bidirectional_messages(4, 0);
  election.unblock_bidirectional_messages(4, 1);
  call_elections();
  election.run_timesteps(100);
  ASSERT_TRUE(election.quorum_stable(50));
  ASSERT_TRUE(election.election_stable());
  ASSERT_TRUE(election.all_agree_on_leader());
  ASSERT_TRUE(election.check_epoch_agreement());
}

void handles_singly_connected_peon(ElectionLogic::election_strategy strategy)
{
  Election election(5, strategy);
  election.block_bidirectional_messages(0, 1);
  election.block_bidirectional_messages(0, 2);
  election.block_bidirectional_messages(0, 3);
  election.block_bidirectional_messages(0, 4);

  election.start_all();
  election.run_timesteps(20);
  ASSERT_TRUE(election.quorum_stable(5));
  ASSERT_FALSE(election.election_stable());

  election.unblock_bidirectional_messages(0, 1);
  election.run_timesteps(100);
  ASSERT_TRUE(election.quorum_stable(50));
  ASSERT_TRUE(election.election_stable());
  ASSERT_TRUE(election.all_agree_on_leader());
  ASSERT_TRUE(election.check_epoch_agreement());

  election.block_bidirectional_messages(0, 1);
  election.unblock_bidirectional_messages(0, 4);
  for (auto& i : election.electors) {
    i.second->trigger_new_election();
  }
  election.run_timesteps(15);
  ASSERT_TRUE(election.quorum_stable(50));
  ASSERT_TRUE(election.election_stable());
  ASSERT_TRUE(election.all_agree_on_leader());
  ASSERT_TRUE(election.check_epoch_agreement());
}

ConnectionReport *get_connection_reports(ConnectionTracker& ct) {
  return &ct.my_reports;
}
map<int,ConnectionReport> *get_peer_reports(ConnectionTracker& ct) {
  return &ct.peer_reports;
}
void handles_outdated_scoring(ElectionLogic::election_strategy strategy)
{
  Election election(3, strategy, 5); // ping every 5 timesteps so they start elections before settling scores!

  // start everybody up and run for a bit
  election.start_all();
  election.run_timesteps(20);
  ASSERT_TRUE(election.quorum_stable(5));
  ASSERT_TRUE(election.election_stable());
  ASSERT_TRUE(election.all_agree_on_leader());
  ASSERT_TRUE(election.check_epoch_agreement());

  // now mess up the scores to disagree
  ConnectionTracker& ct0 = election.electors[0]->peer_tracker;
  ConnectionReport& cr0 = *get_connection_reports(ct0);
  cr0.history[1] = 0.5;
  cr0.history[2] = 0.5;
  ct0.increase_version();
  ConnectionTracker& ct1 = election.electors[1]->peer_tracker;
  ConnectionReport& cr1 = *get_connection_reports(ct1);
  cr1.history[0] = 0.5;
  cr1.history[2] = 0.5;
  ct1.increase_version();
  ConnectionTracker& ct2 = election.electors[2]->peer_tracker;
  ConnectionReport& cr2 = *get_connection_reports(ct2);
  cr2.history[0] = 0.5;
  map<int,ConnectionReport>&cp2 = *get_peer_reports(ct2);
  cp2[0].history[2] = 0;
  cp2[1].history[2] = 0;
  ct2.increase_version();
  election.ping_interval = 0; // disable pinging to update the scores
  ldout(g_ceph_context, 5) << "mangled the scores to be different" << dendl;

  election.start_all();
  election.run_timesteps(50);
  ASSERT_TRUE(election.quorum_stable(30));
  ASSERT_TRUE(election.election_stable());
  ASSERT_TRUE(election.all_agree_on_leader());
  ASSERT_TRUE(election.check_epoch_agreement());
}

void handles_disagreeing_connectivity(ElectionLogic::election_strategy strategy)
{
  Election election(5, strategy, 5); // ping every 5 timesteps so they start elections before settling scores!

  // start everybody up and run for a bit
  election.start_all();
  election.run_timesteps(20);
  ASSERT_TRUE(election.quorum_stable(5));
  ASSERT_TRUE(election.election_stable());
  ASSERT_TRUE(election.all_agree_on_leader());
  ASSERT_TRUE(election.check_epoch_agreement());

  // block all the connections
  for (int i = 0; i < 5; ++i) {
    for (int j = i+1; j < 5; ++j) {
      election.block_bidirectional_messages(i, j);
    }
  }

  // now start them electing, which will obviously fail
  election.start_all();
  election.run_timesteps(50); // let them all demote scores of their peers
  ASSERT_FALSE(election.quorum_stable(10));
  ASSERT_FALSE(election.election_stable());

  // now reconnect them, at which point they should start running an election before exchanging scores
  for (int i = 0; i < 5; ++i) {
    for (int j = i+1; j < 5; ++j) {
      election.unblock_bidirectional_messages(i, j);
    }
  }
  election.run_timesteps(100);

  // these will pass if the nodes managed to converge on scores, but I expect failure
  ASSERT_TRUE(election.quorum_stable(5));
  ASSERT_TRUE(election.election_stable());
  ASSERT_TRUE(election.all_agree_on_leader());
  ASSERT_TRUE(election.check_epoch_agreement());
}

void handles_removing_ranks(ElectionLogic::election_strategy strategy)
{
  ceph_assert(strategy == ElectionLogic::CONNECTIVITY);
  for (int deletee = 0; deletee < 5; ++deletee) {
    Election election(5, strategy);
    election.start_all();
    int steps = election.run_timesteps(0);
    ldout(g_ceph_context, 10) << "ran in " << steps << " timesteps" << dendl;
    ASSERT_TRUE(election.election_stable());
    ASSERT_TRUE(election.quorum_stable(6)); // double the timer_steps we use
    ASSERT_TRUE(election.all_agree_on_leader());
    ASSERT_TRUE(election.check_epoch_agreement());
    election.remove_elector(deletee);
    ldout(g_ceph_context, 1) << "removed rank " << deletee << " from set" << dendl;
    election.start_all();
    steps = election.run_timesteps(0);
    ASSERT_TRUE(election.election_stable());
    ASSERT_TRUE(election.quorum_stable(6)); // double the timer_steps we use
    ASSERT_TRUE(election.all_agree_on_leader());
    ASSERT_TRUE(election.check_epoch_agreement());
  }
  {
    Election election(7, strategy);
    for (int i = 0; i < (7 - 3); ++i) {
      election.start_all();
      election.remove_elector(0);
      int steps = election.run_timesteps(0);
      ldout(g_ceph_context, 1) << "ran in " << steps << " timesteps" << dendl;
      ASSERT_TRUE(election.election_stable());
      ASSERT_TRUE(election.quorum_stable(6)); // double the timer_steps we use
      ASSERT_TRUE(election.all_agree_on_leader());
      ASSERT_TRUE(election.check_epoch_agreement());
    }
  }
}

// TODO: write a test with more complicated connectivity graphs and make sure
// they are stable with multiple disconnected ranks pinging peons

// TODO: Write a test that disallowing and disconnecting 0 is otherwise stable?

// TODO: figure out how to test for bumping election epochs with changing scores,
// a la what happened in run
// http://pulpito.ceph.com/gregf-2019-11-26_10:50:50-rados:monthrash-wip-elector-distro-basic-mira/

#define test_classic(utest) TEST(classic, utest) { utest(ElectionLogic::CLASSIC); }

#define test_disallowed(utest) TEST(disallowed, utest) { utest(ElectionLogic::DISALLOW); }

#define test_connectivity(utest) TEST(connectivity, utest) { utest(ElectionLogic::CONNECTIVITY); }


// TODO: test for expected failures; gtest probably supports that?
test_classic(single_startup_election_completes)
test_classic(everybody_starts_completes)
test_classic(blocked_connection_continues_election)
test_classic(converges_after_flapping)

test_disallowed(single_startup_election_completes)
test_disallowed(everybody_starts_completes)
test_disallowed(blocked_connection_continues_election)
test_disallowed(disallowed_doesnt_win)
test_disallowed(converges_after_flapping)

/* skip single_startup_election_completes because we crash
 on init conditions. That's fine since as noted above it's not
 quite following the rules anyway. */
test_connectivity(everybody_starts_completes)
test_connectivity(blocked_connection_converges_election)
test_connectivity(disallowed_doesnt_win)
test_connectivity(converges_after_flapping)
test_connectivity(converges_while_flapping)
test_connectivity(netsplit_with_disallowed_tiebreaker_converges)
test_connectivity(handles_singly_connected_peon)
test_connectivity(handles_disagreeing_connectivity)
test_connectivity(handles_outdated_scoring)
test_connectivity(handles_removing_ranks)
